using ModemAPI;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Threading.Channels;

string[] config = File.ReadAllLines("config.txt");
if (config[0] != "client")
{
    Console.WriteLine("Client config parsing error: terminating");
    Thread.Sleep(5000);
    throw new FormatException("config line 1 not \"client\"");
}
string websocketProviderUrl = config[1];
string destination = config[2];
string port = config[3];
string verbosity = config[4];
string bigpings = config[5];
string virtualOrCiocil = config[6];
string wiretype = config[7];
// optional ninth line: seconds, that a UDP client may stay silent in both directions, before it is forgotten and the other
// bridge is told to close its session (udp_reset); 0 keeps clients forever. A client, that comes back later, gets a new connection
int idleTimeoutSeconds = config.Length > 8 && int.TryParse(config[8], out int parsedIdleTimeout) ? parsedIdleTimeout : 180;
bool verbose = verbosity == "verbose";
// one shared instance instead of allocating a new Address for every packet
Address destinationAddress = new(destination);

IModem modem;
if (virtualOrCiocil == "virtual")
{
    VirtualModem modem_ = new(websocketProviderUrl, new(), rawWs:wiretype == "websock");
    modem_.OnReconnectWebsocket += delegate ()
    {
        Console.WriteLine("Raw Websocket is reconnecting...");
    };
    modem_.OnSuccessReconnectWebsocket += delegate ()
    {
        Console.WriteLine("Raw Websocket has reconnected successfully!");
    };
    modem = modem_;
}
else if (virtualOrCiocil == "ciocil")
{
    L1Types wt = L1Types.L1_SERIAL;
    if (wiretype == "tcp")
    {
        wt = L1Types.L1_INET_TCP;
    }
    else if (wiretype == "serport")
    {
        wt = L1Types.L1_SERIAL;
    }
    else if (wiretype == "udp")
    {
        // line 2 is "ip:port" of the address machine's UDP line, the speed isn't needed
        wt = L1Types.L1_INET_UDP;
    }
    string[] wire = websocketProviderUrl.Split(' ');
    LowLatencyPhysicalModem modem_ = new(wire[0], wire.Length > 1 ? int.Parse(wire[1]) : 0, wt, true);
    modem_.AttachCRCMismatchEvent(delegate ()
    {
        Console.WriteLine("CRC-32 mismatched on the Level Two of the tetronet stack!");
    });
    modem_.InternalErrorHappened += delegate (Exception error, ErrorEmitter errorEmitter)
    {
        Console.WriteLine($"Physical error sent by {errorEmitter}: {error}");
    };
    modem = modem_;
}
else
{
    throw new FormatException("you must use virtual for socket.io connection or ciocil for low latency serial connections");
}
modem.Dial();
Console.Write("Connecting");
long lastDial = Environment.TickCount64;
while (!modem.IsModemConnected)
{
    Console.Write(".");
    Thread.Sleep(10);
    // a connection request over a UDP line can get lost, and the address machine may still hold the line of a
    // previous run until its timeout: a physical modem just dials again (VirtualModem must not, it would start a second connection)
    if (modem is LowLatencyPhysicalModem && Environment.TickCount64 - lastDial > 2000)
    {
        modem.Dial();
        lastDial = Environment.TickCount64;
    }
}
Console.WriteLine("OK");
Console.WriteLine("Connected to the Tetronet with address " + (modem.LocalModemAddress ?? throw new NullAddressException()).AddressValue);

// The address machine keeps the line of a physical modem, that vanished without a word, until its timeout (80-135 s seen
// over UDP), and nothing can connect to that line until then: disconnect on Ctrl+C, Ctrl+Break, closing the console window,
// SIGTERM and a normal exit. VirtualModem doesn't need it: the server sees its TCP connection close
int disconnected = 0;
void DisconnectOnExit()
{
    if (modem is not LowLatencyPhysicalModem || Interlocked.Exchange(ref disconnected, 1) == 1)
    {
        return;
    }
    try
    {
        // the request is a single datagram and can get lost: repeated until the address machine answers, 0.6 s at most
        for (int attempt = 0; attempt < 3 && modem.IsModemConnected; attempt++)
        {
            modem.Drop(false);
            for (int i = 0; i < 20 && modem.IsModemConnected; i++)
            {
                Thread.Sleep(10);
            }
        }
        Console.WriteLine(modem.IsModemConnected ? "Disconnect request sent, but not confirmed" : "Disconnected from the Tetronet");
    }
    catch (Exception ex)
    {
        Console.WriteLine($"Failed to disconnect: {ex.Message}");
    }
}
PosixSignalRegistration[] exitSignals =
[
    PosixSignalRegistration.Create(PosixSignal.SIGINT, _ => DisconnectOnExit()),
    PosixSignalRegistration.Create(PosixSignal.SIGQUIT, _ => DisconnectOnExit()),
    PosixSignalRegistration.Create(PosixSignal.SIGHUP, _ => DisconnectOnExit()),
    PosixSignalRegistration.Create(PosixSignal.SIGTERM, _ => DisconnectOnExit())
];
// the handler keeps the registrations alive: a collected registration stops catching its signal
AppDomain.CurrentDomain.ProcessExit += delegate { DisconnectOnExit(); GC.KeepAlive(exitSignals); };

// Control packets go through a single sender task, so they never wait behind the UDP data.
// Every modem kind serializes transmissions itself (RAWWS and Socket.IO VirtualModem, LowLatencyPhysicalModem),
// so UDP data skips the queue and is sent right from the UDP receive thread.
TetronetSender sender = new(modem, verbose, directData: true);
// datagrams of a client, that wait in the socket together, go to the other bridge as one packet (see UdpBatch)
int maxBatchBytes = UdpBatch.MaxBytesFor(modem);
Console.WriteLine($"Datagrams waiting together go as one packet of up to {maxBatchBytes} bytes, when the other bridge takes batches");

// create the udp server
UdpClient udpServer = new(int.Parse(port));
// Making anormous buffer size for this UDP client.
udpServer.Client.ReceiveBufferSize = 16 * 1024 * 1024; // 16 Mbytes
udpServer.Client.SendBufferSize = 16 * 1024 * 1024;
SocketBuffers.WarnIfLimited(udpServer.Client, 16 * 1024 * 1024);
if (OperatingSystem.IsWindows())
{
    // Without this an ICMP "port unreachable" from any one client makes ReceiveAsync throw
    // ConnectionReset on the shared server socket, stalling every other client.
    const int SIO_UDP_CONNRESET = -1744830452;
    udpServer.Client.IOControl(SIO_UDP_CONNRESET, [0, 0, 0, 0], null);
}
Console.WriteLine($"UDP server listening on port {port}");

// store active UDP clients by remote endpoint and by connectionId
ConcurrentDictionary<IPEndPoint, UdpClientInfo> activeConnections = new();
ConcurrentDictionary<uint, UdpClientInfo> connectionsById = new();

ConcurrentDictionary<uint, long> pendingPings = []; // ping connection ID -> timestamp

void RemoveConnection(UdpClientInfo clientInfo)
{
    // only this client: a new one from the same endpoint may have taken its place already
    activeConnections.TryRemove(new KeyValuePair<IPEndPoint, UdpClientInfo>(clientInfo.RemoteEndPoint, clientInfo));
    connectionsById.TryRemove(new KeyValuePair<uint, UdpClientInfo>(clientInfo.ConnectionId, clientInfo));
}

// clients, that stay silent for idleTimeoutSeconds in both directions, are forgotten: without it the tables only grow
if (idleTimeoutSeconds > 0)
{
    _ = Task.Run(async delegate ()
    {
        long timeoutMs = idleTimeoutSeconds * 1000L;
        while (true)
        {
            await Task.Delay(TimeSpan.FromSeconds(Math.Clamp(idleTimeoutSeconds / 4.0, 1, 30)));
            long now = Environment.TickCount64;
            foreach (UdpClientInfo client in activeConnections.Values)
            {
                if (now - client.LastActivity <= timeoutMs)
                {
                    continue;
                }
                RemoveConnection(client);
                // the other bridge closes its socket of this connection too
                sender.SendControl([0x00], destinationAddress, "udp_reset", client.ConnectionId);
                Console.WriteLine($"UDP client {client.RemoteEndPoint} (connection {client.ConnectionId}) was silent for {idleTimeoutSeconds} s: forgotten");
            }
        }
    });
}

// handle single ping
if (bigpings == "singleping")
{
    Console.WriteLine($"Ping sent with Connection ID of 500000000");
    sender.SendControl([0x00], destinationAddress, "ping", 500000000);
}

// Ping task
_ = Task.Run(async delegate ()
{
    uint currentPingConid = 0;
    while (true)
    {
        try
        {
            // Transmit different data in a ping packet to prevent network from caching (which btw violates the tetronet spec) the request
            if (bigpings == "bigping")
            {
                byte[] pingData = new byte[Random.Shared.Next(25000)];
                Random.Shared.NextBytes(pingData);
                Console.WriteLine($"Ping sent with Connection ID of {currentPingConid}");
                pendingPings[currentPingConid] = DateTime.Now.Ticks;
                sender.SendControl(pingData, destinationAddress, "ping", currentPingConid);
            }
            else if (bigpings == "ping")
            {
                Console.WriteLine($"Ping sent with Connection ID of {currentPingConid}");
                pendingPings[currentPingConid] = DateTime.Now.Ticks;
                sender.SendControl([0x00], destinationAddress, "ping", currentPingConid);
            }
            else
            {
                return;
            }
            currentPingConid++;
        }
        catch
        {
            Console.WriteLine("Failed to transmit ping: refused");
        }
        await Task.Delay(Random.Shared.Next(100, 10000));
    }
});

// incoming from tetronet data processor
// (runs on the modem's reader thread, so it must not block)
modem.AttachReceiveEventNoUnfragment(delegate (Packet data, Action k)
{
    switch (data.QueryType)
    {
        case "udp":
            if (data.Transmitter.AddressValue != destination) return;
            if (connectionsById.TryGetValue(data.ConnectionID, out UdpClientInfo? clientInfo))
            {
                // a client, that only receives, is active too
                clientInfo.Touch();
                // send dgram to the correct client
                byte[] dataBytes = data.DataBytes;
                try
                {
                    udpServer.Client.SendTo(dataBytes, SocketFlags.None, clientInfo.RemoteEndPoint);
                    if (verbose) Console.WriteLine($"Sent {dataBytes.Length} bytes to UDP client {clientInfo.RemoteEndPoint} for connection {data.ConnectionID}");
                }
                catch (Exception ex)
                {
                    if (verbose) Console.WriteLine($"Error sending UDP to client: {ex.Message}");
                    RemoveConnection(clientInfo);
                }
            }
            else
            {
                Console.WriteLine($"Client wasn't found: {data.ConnectionID}");
            }
            break;
        case UdpBatch.QueryType:
            if (data.Transmitter.AddressValue != destination) return;
            if (connectionsById.TryGetValue(data.ConnectionID, out UdpClientInfo? batchInfo))
            {
                batchInfo.Touch();
                try
                {
                    ReadOnlySpan<byte> rest = data.DataBytes;
                    int sent = 0;
                    while (UdpBatch.TryTakeNext(ref rest, out ReadOnlySpan<byte> datagram))
                    {
                        udpServer.Client.SendTo(datagram, SocketFlags.None, batchInfo.RemoteEndPoint);
                        sent++;
                    }
                    if (verbose) Console.WriteLine($"Sent {sent} datagrams of a batch to UDP client {batchInfo.RemoteEndPoint} for connection {data.ConnectionID}");
                }
                catch (Exception ex)
                {
                    if (verbose) Console.WriteLine($"Error sending UDP to client: {ex.Message}");
                    RemoveConnection(batchInfo);
                }
            }
            else
            {
                Console.WriteLine($"Client wasn't found: {data.ConnectionID}");
            }
            break;
        case "udp_caps":
            // the other bridge answers the offer of udp_connect: from now on this connection's datagrams may go in batches
            if (data.Transmitter.AddressValue == destination && UdpBatch.IsOffered(data.DataBytes) && connectionsById.TryGetValue(data.ConnectionID, out UdpClientInfo? capsInfo))
            {
                capsInfo.PeerTakesBatches = true;
                Console.WriteLine($"Connection {data.ConnectionID}: the other bridge takes batched datagrams");
            }
            break;
        case "udp_heartbeat":
            if (verbose && data.Transmitter.AddressValue == destination && connectionsById.TryGetValue(data.ConnectionID, out UdpClientInfo? hbInfo))
            {
                Console.WriteLine($"Heartbeat for connection {data.ConnectionID} - {hbInfo.RemoteEndPoint}");
            }
            break;
        case "udp_reset":
            if (data.Transmitter.AddressValue != destination) return;
            if (connectionsById.TryGetValue(data.ConnectionID, out UdpClientInfo? resetInfo))
            {
                Console.WriteLine($"Received UDP_RESET for connection {data.ConnectionID}");
                RemoveConnection(resetInfo);
            }
            else
            {
                Console.WriteLine($"Failed to reset for connection {data.ConnectionID}");
            }
            break;
        case "pong":
            if (pendingPings.TryRemove(data.ConnectionID, out long pingTimestamp))
            {
                Console.WriteLine($"Pong received with Connection ID of {data.ConnectionID} in {(DateTime.Now.Ticks - pingTimestamp) / 10000m}ms");
            }
            break;
    }
});

// the client of a UDP endpoint; a new endpoint gets a new connection and a udp_connect to the other bridge
UdpClientInfo ClientFor(IPEndPoint remoteEndPoint)
{
    if (activeConnections.TryGetValue(remoteEndPoint, out UdpClientInfo? clientInfo))
    {
        clientInfo.Touch();
        return clientInfo;
    }
    uint connectionId;
    do
    {
        connectionId = (uint)Random.Shared.NextInt64(uint.MaxValue);
        clientInfo = new UdpClientInfo(connectionId, remoteEndPoint);
    }
    while (!connectionsById.TryAdd(connectionId, clientInfo));
    activeConnections[remoteEndPoint] = clientInfo;

    Console.WriteLine($"NEW UDP CLIENT! Assigned ID: {connectionId} from {remoteEndPoint}");

    // the last line offers batches; a bridge, that takes them, answers udp_caps, an older one doesn't read it and never answers
    byte[] connectData = System.Text.Encoding.UTF8.GetBytes($"UDP connection from {remoteEndPoint}\n{UdpBatch.Capability}");
    // on this thread, so the first datagram right after it can't overtake it (the other bridge drops data without a session)
    sender.SendControlBeforeData(connectData, destinationAddress, "udp_connect", connectionId);
    Console.WriteLine($"UDP connect sent for connection {connectionId}");
    return clientInfo;
}

// sends what was collected for a client: a lone datagram as "udp", as always, several ones as one "udp_batch"
void ForwardToTetronet(UdpClientInfo client, byte[] batch, int length, int count)
{
    if (verbose) Console.WriteLine($"Received UDP data from {client.RemoteEndPoint}: {length - UdpBatch.LengthPrefix * count} bytes in {count} datagram(s)");
    if (count == 1)
    {
        sender.SendData(batch.AsSpan(UdpBatch.LengthPrefix, length - UdpBatch.LengthPrefix).ToArray(), destinationAddress, "udp", client.ConnectionId);
    }
    else
    {
        sender.SendData(batch.AsSpan(0, length).ToArray(), destinationAddress, UdpBatch.QueryType, client.ConnectionId);
    }
}

// start UDP data processor (a dedicated thread: with directData it blocks in LowLevelTransmit)
new Thread(() =>
{
    // datagrams are read straight into the batch, each after the 2-byte length of its frame;
    // a datagram of any size still fits after a batch, that is just under the limit
    byte[] batch = new byte[maxBatchBytes + UdpBatch.LengthPrefix + UdpBatch.MaxDatagram];
    int length = 0, count = 0;
    UdpClientInfo? batchClient = null;
    EndPoint anyEndPoint = new IPEndPoint(IPAddress.Any, 0);
    while (true)
    {
        int rxLen;
        bool more;
        EndPoint from = anyEndPoint;
        try
        {
            // read dgram
            rxLen = udpServer.Client.ReceiveFrom(batch, length + UdpBatch.LengthPrefix, UdpBatch.MaxDatagram, SocketFlags.None, ref from);
            more = udpServer.Client.Available > 0;
        }
        catch (Exception ex)
        {
            if (verbose) Console.WriteLine($"UDP receive error: {ex.Message}");
            // what was collected still goes out
            if (batchClient != null)
            {
                ForwardToTetronet(batchClient, batch, length, count);
                batchClient = null;
                length = count = 0;
            }
            if (ex is not SocketException)
            {
                Thread.Sleep(100);
            }
            continue;
        }
        UdpClientInfo clientInfo = ClientFor((IPEndPoint)from);

        // a datagram of another client, or one, that doesn't fit: the collected ones go first, this one starts a new batch
        if (batchClient != null && (batchClient != clientInfo || length + UdpBatch.LengthPrefix + rxLen > maxBatchBytes))
        {
            ForwardToTetronet(batchClient, batch, length, count);
            batch.AsSpan(length + UdpBatch.LengthPrefix, rxLen).CopyTo(batch.AsSpan(UdpBatch.LengthPrefix));
            length = count = 0;
        }
        BinaryPrimitives.WriteUInt16BigEndian(batch.AsSpan(length), (ushort)rxLen);
        length += UdpBatch.LengthPrefix + rxLen;
        count++;
        batchClient = clientInfo;

        // the datagrams already waiting join the batch, while there is room and the other bridge takes batches
        if (clientInfo.PeerTakesBatches && length < maxBatchBytes)
        {
            if (!more)
            {
                // this thread reads faster, than datagrams come, so few wait at a time: giving the core to the threads, that
                // wait for it (the modem's sender, the other direction), lets more come meanwhile (x2-3 -> x10-20 datagrams
                // per packet on one core). With no thread waiting it returns at once, so an idle bridge doesn't delay anything
                Thread.Yield();
                try
                {
                    more = udpServer.Client.Available > 0;
                }
                catch (SocketException)
                {
                    more = false;
                }
            }
            if (more)
            {
                continue;
            }
        }
        ForwardToTetronet(clientInfo, batch, length, count);
        batchClient = null;
        length = count = 0;
    }
}) { IsBackground = true, Name = "UDP receive" }.Start();

// background monitoring for the active connections
if (!verbose)
{
    await Task.Delay(Timeout.Infinite);
}
while (true)
{
    await Task.Delay(1000);
    // the LowLatency modem drops packets silently, when its line can't keep up (DropPacketsWhenOverloaded): shown here, so an overload is seen
    string modemDropped = modem is LowLatencyPhysicalModem llModem ? $", dropped by the modem: {llModem.LocallyDroppedPacketsCounter}" : "";
    Console.WriteLine($"Active UDP clients: {activeConnections.Count}, queued to Tetronet: {sender.QueuedData}, dropped: {sender.DroppedData}{modemDropped}");

    foreach (var client in activeConnections.Values)
    {
        Console.WriteLine($"  - Connection {client.ConnectionId}: {client.RemoteEndPoint}");
    }
}

sealed class UdpClientInfo(uint connectionId, IPEndPoint remoteEndPoint)
{
    public uint ConnectionId { get; } = connectionId;
    public IPEndPoint RemoteEndPoint { get; } = remoteEndPoint;
    private long lastActivity = Environment.TickCount64;
    /// <summary>When a datagram went through last, in either direction (Environment.TickCount64).</summary>
    public long LastActivity => Volatile.Read(ref lastActivity);
    private volatile bool peerTakesBatches;
    /// <summary>The other bridge answered udp_caps: it takes udp_batch packets of this connection.</summary>
    public bool PeerTakesBatches { get => peerTakesBatches; set => peerTakesBatches = value; }

    public void Touch()
    {
        // written at most once a second: two threads (UDP receive and the modem's reader) touch every client
        long now = Environment.TickCount64;
        if (now - Volatile.Read(ref lastActivity) >= 1000)
        {
            Volatile.Write(ref lastActivity, now);
        }
    }
}

/// <summary>
/// "udp_batch": several UDP datagrams of one connection in one tetronet packet, each as a 2-byte big-endian length and the datagram.
/// The tetronet costs per packet, not per byte (the modem, the address machine, the websocket, the other bridge): the same
/// packet rate carries 1.4 KB per packet of VPN traffic, but ~60 KB per packet of LMDTP. Only datagrams, that already wait
/// in the socket, are put together, so batching adds no delay: a lone datagram goes out at once, as "udp".
/// The bridges agree on it: InternetToTetronetUdp offers it in udp_connect, TetronetToInternetUdp answers udp_caps, and each
/// one sends batches only to a bridge, that takes them, so either bridge works with an older other one.
/// The same class is in both bridges, keep them alike.
/// </summary>
static class UdpBatch
{
    public const string QueryType = "udp_batch";
    /// <summary>What udp_connect offers (on its last line) and udp_caps answers.</summary>
    public const string Capability = "batch";
    public const int LengthPrefix = 2;
    /// <summary>Room for one datagram: the most an IPv4 UDP datagram can carry is 65507 bytes.</summary>
    public const int MaxDatagram = 65535;
    /// <summary>
    /// Bytes of one batch packet at most: ~23 datagrams of 1.4 KB, so a lost packet doesn't take too many with it,
    /// and the packet with its header is still one datagram of a UDP line.
    /// </summary>
    public const int DefaultMaxBytes = 32 * 1024;
    // the header of a tetronet packet with both addresses (up to 255 bytes each), the query type and the CRC
    private const int PacketHeaderAllowance = 1024;

    /// <summary>The batch limit for a modem: smaller than the default, when the address machine gave a smaller packet MTU.</summary>
    public static int MaxBytesFor(IModem modem)
    {
        if (modem is LowLatencyPhysicalModem llModem && llModem.PacketMTU > 0)
        {
            return Math.Max(0, Math.Min(DefaultMaxBytes, llModem.PacketMTU - PacketHeaderAllowance));
        }
        return DefaultMaxBytes;
    }

    public static bool IsOffered(byte[] payload)
    {
        return payload.AsSpan().IndexOf("batch"u8) >= 0;
    }

    /// <summary>Takes the next datagram off the front of a batch; false at the end, or when the rest is damaged.</summary>
    public static bool TryTakeNext(ref ReadOnlySpan<byte> rest, out ReadOnlySpan<byte> datagram)
    {
        datagram = default;
        if (rest.Length < LengthPrefix)
        {
            return false;
        }
        int length = BinaryPrimitives.ReadUInt16BigEndian(rest);
        if (rest.Length < LengthPrefix + length)
        {
            return false;
        }
        datagram = rest.Slice(LengthPrefix, length);
        rest = rest[(LengthPrefix + length)..];
        return true;
    }
}

static class SocketBuffers
{
    /// <summary>
    /// Says so, when the system gave a socket smaller buffers, than asked: Linux cuts them to net.core.rmem_max and
    /// net.core.wmem_max (about 208 KB by default) without an error, and then a burst overflows them and is lost.
    /// The UDP lines of ModemAPI ask for 16 MB too, so the same limit cuts them.
    /// </summary>
    public static void WarnIfLimited(Socket socket, int requested)
    {
        try
        {
            // Linux reports twice the size it uses, so a full size reads back as at least the requested one
            if (socket.ReceiveBufferSize < requested || socket.SendBufferSize < requested)
            {
                Console.WriteLine($"WARNING: the system limited the UDP buffers to {socket.ReceiveBufferSize / 1024} KB / {socket.SendBufferSize / 1024} KB instead of {requested / 1024} KB, so bursts get lost.");
                Console.WriteLine("         On Linux: sudo sysctl -w net.core.rmem_max=16777216 net.core.wmem_max=16777216 (and the same in /etc/sysctl.d/ to keep it after a reboot)");
            }
        }
        catch (SocketException)
        {
        }
    }
}

/// <summary>
/// Serializes every transmission into the modem from one background task.
/// Control packets (connect/reset/ping) are never dropped and go out first;
/// UDP data goes through a bounded queue and the oldest datagrams are dropped
/// when the Tetronet link can't keep up, so latency doesn't grow without limit.
/// </summary>
sealed class TetronetSender
{
    private readonly record struct Outgoing(byte[] Data, Address Address, string QueryType, uint ConnectionId);

    private readonly IModem modem;
    private readonly bool verbose;
    private readonly bool directData;
    private readonly Channel<Outgoing> control = Channel.CreateUnbounded<Outgoing>(new() { SingleReader = true });
    private readonly Channel<Outgoing> data;
    // One permit per queued item. Waiting on both channels' WaitToReadAsync instead would
    // cancel the previous waiter of the single-reader channel on every packet
    // (OperationCanceledException each time).
    private readonly SemaphoreSlim itemsAvailable = new(0);
    private long droppedData;

    public long DroppedData => Interlocked.Read(ref droppedData);
    public int QueuedData => data.Reader.Count;

    /// <param name="directData">Transmit UDP data right on the caller's thread instead of queueing it.
    /// Only for modems that serialize concurrent transmissions themselves (VirtualModem over RAWWS or Socket.IO, LowLatencyPhysicalModem),
    /// and the caller must be a dedicated thread: LowLevelTransmit blocks until the frame is sent.</param>
    public TetronetSender(IModem modem, bool verbose, bool directData, int dataCapacity = 4096)
    {
        this.modem = modem;
        this.verbose = verbose;
        this.directData = directData;
        data = Channel.CreateBounded<Outgoing>(new BoundedChannelOptions(dataCapacity)
        {
            SingleReader = true,
            FullMode = BoundedChannelFullMode.DropOldest
        }, delegate (Outgoing _) { Interlocked.Increment(ref droppedData); });
        Task.Factory.StartNew(Run, TaskCreationOptions.LongRunning);
    }

    public void SendControl(byte[] bytes, Address address, string queryType, uint connectionId)
    {
        if (control.Writer.TryWrite(new(bytes, address, queryType, connectionId))) itemsAvailable.Release();
    }

    /// <summary>
    /// A control packet, that the data sent next by the same thread must not overtake (udp_connect before the first datagram):
    /// with directData it goes right on the caller's thread too, otherwise through the control queue, that goes before the data.
    /// </summary>
    public void SendControlBeforeData(byte[] bytes, Address address, string queryType, uint connectionId)
    {
        if (directData)
        {
            TransmitNow(bytes, address, queryType, connectionId);
            return;
        }
        SendControl(bytes, address, queryType, connectionId);
    }

    public void SendData(byte[] bytes, Address address, string queryType, uint connectionId)
    {
        if (directData)
        {
            // saves waking the sender thread for every datagram
            TransmitNow(bytes, address, queryType, connectionId);
            return;
        }
        // with DropOldest a dropped item leaves a spare permit; Run just finds nothing and waits again
        if (data.Writer.TryWrite(new(bytes, address, queryType, connectionId))) itemsAvailable.Release();
    }

    private void TransmitNow(byte[] bytes, Address address, string queryType, uint connectionId)
    {
        try
        {
            modem.LowLevelTransmit(bytes, address, queryType, connectionId);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Transmit failed ({queryType}, conn {connectionId}): {ex.Message}");
        }
    }

    private void Run()
    {
        while (true)
        {
            itemsAvailable.Wait();
            if (!control.Reader.TryRead(out Outgoing item) && !data.Reader.TryRead(out item))
            {
                continue;
            }
            try
            {
                modem.LowLevelTransmit(item.Data, item.Address, item.QueryType, item.ConnectionId);
                if (verbose && item.QueryType == "udp") Console.WriteLine($"Transmitted {item.Data.Length} bytes to Tetronet (conn {item.ConnectionId})");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Transmit error ({item.QueryType}, conn {item.ConnectionId}): {ex.Message}");
            }
        }
    }
}
