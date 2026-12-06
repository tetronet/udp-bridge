using ModemAPI;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Threading.Channels;

Console.WriteLine("UDP-Bridge v1.0 (Optimized for Tetronet)");

string[] config = File.ReadAllLines("config.txt");

Address? wantedAddress = null;
if (File.Exists("ci_address.txt"))
{
    wantedAddress = new(File.ReadAllText("ci_address.txt"));
}
if (config[0] != "server")
{
    Console.WriteLine("Server config parsing error: terminating");
    Thread.Sleep(5000);
    throw new FormatException("config line 1 not \"server\"");
}
string wsProvider = config[1];
// parsed once instead of on every udp_connect
IPAddress targetAddress = IPAddress.Parse(config[2]);
int targetPort = int.Parse(config[3]);
bool verbose = config[4] == "verbose";
IModem modem;
if (config[5] == "virtual")
{
    modem = new VirtualModem(wsProvider, new(wantedAddress ?? new(), true, null), rawWs:true);
}
else if (config[5] == "ciocil")
{
    // optional seventh line: the wire type, "serport" (default), "tcp" or "udp" ("ip:port" of the address machine's UDP line on line 2)
    string wiretype = config.Length > 6 ? config[6] : "serport";
    L1Types wt = wiretype switch
    {
        "tcp" => L1Types.L1_INET_TCP,
        "udp" => L1Types.L1_INET_UDP,
        _ => L1Types.L1_SERIAL
    };
    string[] wire = wsProvider.Split(' ');
    LowLatencyPhysicalModem mdm = new(wire[0], wire.Length > 1 ? int.Parse(wire[1]) : 0, wt, true);
    mdm.InternalErrorHappened += delegate (Exception error, ErrorEmitter errorEmitter)
    {
        Console.WriteLine($"[ERROR]: Physical error sent by {errorEmitter}: {error.Message}");
    };
    mdm.AttachCRCMismatchEvent(delegate ()
    {
        Console.WriteLine("[WARNING]: CRC-32 Mismatched on the Level One");
    });
    mdm.L1DroppedData += delegate (L1DropBytesReasons reason, int count)
    {
        Console.WriteLine($"[WARNING]: Level One dropped {count} bytes, reason is {reason}");
    };
    modem = mdm;
}
else
{
    throw new FormatException("sixth line of the config must be \"virtual\" for tetronet over socket.io or \"ciocil\" for tetronet over serial (LL-CIoCIL-mini)");
}
Console.WriteLine("[EVENT]: Preparing to connect");
modem.Dial();
Console.Write("[PROCESS]: Connecting");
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
Console.WriteLine("[INFO]: Connected to tetronet with address " + (modem.LocalModemAddress ?? throw new NullAddressException()).AddressValue);
File.WriteAllText("ci_address.txt", modem.LocalModemAddress.AddressValue);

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
        Console.WriteLine(modem.IsModemConnected ? "[WARNING]: Disconnect request sent, but not confirmed" : "[INFO]: Disconnected from the tetronet");
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[ERROR]: Failed to disconnect: {ex.Message}");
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

// All transmissions go through a single sender task: VirtualModem's raw websocket
// does not allow concurrent SendAsync calls (it reconnects on that error), and every
// UDP reader loop below would otherwise call LowLevelTransmit in parallel.
// both modem kinds used here (RAWWS VirtualModem, LowLatencyPhysicalModem) serialize transmissions
// themselves, so UDP data skips the queue
TetronetSender sender = new(modem, verbose, directData: true);
// datagrams of a session, that wait in the socket together, go to the other bridge as one packet (see UdpBatch)
int maxBatchBytes = UdpBatch.MaxBytesFor(modem);
Console.WriteLine($"[INFO]: Datagrams waiting together go as one packet of up to {maxBatchBytes} bytes, when the other bridge takes batches");

// ConnectionID -> UDP session (socket + tetronet address of the peer)
ConcurrentDictionary<uint, UdpSession> udpSessions = [];
// the buffers of the first session show, whether the system limits them (they are the same for all)
int bufferLimitChecked = 0;

modem.AttachReceiveEventNoUnfragment(delegate (Packet received, Action k)
{
    // runs on the modem's reader thread, so nothing here may block
    if (verbose)
    {
        Console.WriteLine($"[INFO]: Type: {received.QueryType}");
        Console.WriteLine($"        Length: {received.DataBytes.Length}");
        Console.WriteLine($"        ConnectionID: {received.ConnectionID}");
    }

    switch (received.QueryType)
    {
        case "udp":
            if (udpSessions.TryGetValue(received.ConnectionID, out UdpSession? session))
            {
                try
                {
                    session.Client.Client.Send(received.DataBytes, SocketFlags.None);
                    if (verbose) Console.WriteLine($"[EVENT]: Sent UDP datagram of {received.DataBytes.Length} bytes for connection {received.ConnectionID}");
                }
                catch (Exception ex)
                {
                    if (verbose) Console.WriteLine($"[ERROR]: Sending UDP datagram failed: {ex.Message}");
                }
            }
            else if (verbose)
            {
                Console.WriteLine($"[WARNING]: No UDP client for connection {received.ConnectionID}");
            }
            break;
        case UdpBatch.QueryType:
            if (udpSessions.TryGetValue(received.ConnectionID, out UdpSession? batchSession))
            {
                try
                {
                    ReadOnlySpan<byte> rest = received.DataBytes;
                    int sent = 0;
                    while (UdpBatch.TryTakeNext(ref rest, out ReadOnlySpan<byte> datagram))
                    {
                        batchSession.Client.Client.Send(datagram, SocketFlags.None);
                        sent++;
                    }
                    if (verbose) Console.WriteLine($"[EVENT]: Sent {sent} UDP datagrams of a batch for connection {received.ConnectionID}");
                }
                catch (Exception ex)
                {
                    if (verbose) Console.WriteLine($"[ERROR]: Sending UDP datagram failed: {ex.Message}");
                }
            }
            else if (verbose)
            {
                Console.WriteLine($"[WARNING]: No UDP client for connection {received.ConnectionID}");
            }
            break;
        case "ping":
            // Transmit different data in a ping packet to prevent network from caching the request
            if (received.DataBytes.Length < 100)
            {
                sender.SendControl([0x00], received.Transmitter, "pong", received.ConnectionID);
            }
            else
            {
                byte[] pingData = new byte[Random.Shared.Next(30000)];
                Random.Shared.NextBytes(pingData);
                sender.SendControl(pingData, received.Transmitter, "pong", received.ConnectionID);
            }
            Console.WriteLine($"[EVENT]: Response for client's ping packet (ping connection id is {received.ConnectionID}, TTL is {received.RoutersToPass})");
            break;
        case "udp_connect":
            Console.WriteLine("[EVENT]: Received udp_connect packet for connection " + received.ConnectionID);
            if (udpSessions.ContainsKey(received.ConnectionID))
            {
                Console.WriteLine("[ERROR]: Cannot create UDP client, connection already exists: " + received.ConnectionID);
                break;
            }
            UdpClient? udpClient = null;
            try
            {
                Console.WriteLine("[INFO]: Creating UDP client: " + received.ConnectionID);
                Console.WriteLine($"[INFO]: Target IP:Port = {targetAddress}:{targetPort}");

                udpClient = new UdpClient(targetAddress.AddressFamily);
                // the default 64 KB holds ~45 datagrams: a burst of replies from the target overflows it while the reader
                // thread waits for the core (66% lost at 300 Mbit/s on one core). On Linux the size is capped by net.core.rmem_max
                udpClient.Client.ReceiveBufferSize = 4 * 1024 * 1024;
                udpClient.Client.SendBufferSize = 4 * 1024 * 1024;
                if (Interlocked.Exchange(ref bufferLimitChecked, 1) == 0)
                {
                    SocketBuffers.WarnIfLimited(udpClient.Client, 4 * 1024 * 1024);
                }
                udpClient.Connect(targetAddress, targetPort);
                // the other bridge offers batches on the last line of udp_connect; an older one doesn't, and gets single datagrams only
                bool peerTakesBatches = UdpBatch.IsOffered(received.DataBytes);
                UdpSession newSession = new(received.ConnectionID, udpClient, received.Transmitter, peerTakesBatches);
                if (!udpSessions.TryAdd(received.ConnectionID, newSession))
                {
                    udpClient.Dispose();
                    Console.WriteLine("[ERROR]: Cannot create UDP client, connection already exists: " + received.ConnectionID);
                    break;
                }

                // start async reader
                new Thread(() => ReadFromUdp(newSession)) { IsBackground = true, Name = $"UDP {newSession.ConnectionId}" }.Start();
                if (peerTakesBatches)
                {
                    // the answer: this bridge takes batches too, so the other one may send them
                    sender.SendControl(System.Text.Encoding.UTF8.GetBytes(UdpBatch.Capability), received.Transmitter, "udp_caps", received.ConnectionID);
                }

                Console.WriteLine($"[SUCCESS]: Created the client{(peerTakesBatches ? " (batched datagrams both ways)" : "")}! Now there are {udpSessions.Count} clients active");
            }
            catch (Exception e)
            {
                udpClient?.Dispose();
                Console.WriteLine($"[ERROR]: UDP client creation failed: {e}: {e.Message}");
            }
            break;
        case "udp_reset":
            if (udpSessions.TryGetValue(received.ConnectionID, out UdpSession? resetSession))
            {
                // the peer asked for it, so don't echo udp_reset back
                CleanupUdpConnection(resetSession, sendReset: false);
                Console.WriteLine("[INFO]: UDP client was closed (UDP RESET)");
            }
            else
            {
                if (verbose) Console.WriteLine($"[WARNING]: No UDP client for connection {received.ConnectionID}, telling sender to reset");
                sender.SendControl([0x00], received.Transmitter, "udp_reset", received.ConnectionID);
            }
            break;
    }
});

// sends what was collected for a session: a lone datagram as "udp", as always, several ones as one "udp_batch"
// (the packet keeps the array, so it's a fresh copy)
void ForwardToTetronet(UdpSession session, byte[] batch, int length, int count)
{
    if (count == 1)
    {
        sender.SendData(batch.AsSpan(UdpBatch.LengthPrefix, length - UdpBatch.LengthPrefix).ToArray(), session.PeerAddress, "udp", session.ConnectionId);
    }
    else
    {
        sender.SendData(batch.AsSpan(0, length).ToArray(), session.PeerAddress, UdpBatch.QueryType, session.ConnectionId);
    }
    if (verbose) Console.WriteLine($"[EVENT]: Forwarded {count} UDP datagram(s) of {length - UdpBatch.LengthPrefix * count} bytes from {session.ConnectionId} to Tetronet");
}

// reading runs on a dedicated thread per session: with directData it blocks in LowLevelTransmit
void ReadFromUdp(UdpSession session)
{
    // datagrams are read straight into the batch, each after the 2-byte length of its frame;
    // a datagram of any size still fits after a batch, that is just under the limit
    byte[] batch = new byte[maxBatchBytes + UdpBatch.LengthPrefix + UdpBatch.MaxDatagram];
    int length = 0, count = 0;
    try
    {
        while (true)
        {
            int rxLen;
            bool more;
            try
            {
                // read dgram
                Socket socket = session.Client.Client;
                rxLen = socket.Receive(batch, length + UdpBatch.LengthPrefix, UdpBatch.MaxDatagram, SocketFlags.None);
                more = session.PeerTakesBatches && socket.Available > 0;
            }
            catch (SocketException ex) when (ex.SocketErrorCode == SocketError.TimedOut)
            {
                continue;
            }
            catch (Exception) when (!udpSessions.ContainsKey(session.ConnectionId))
            {
                // closed by udp_reset or the dead connection cleanup (a blocking Receive sees that as
                // ObjectDisposedException, SocketException or a null Client, depending on timing)
                break;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[ERROR]: Reading from UDP {session.ConnectionId} failed: {ex.Message}");
                break;
            }

            // sometimes there can be a 0-length dgram, it carries nothing
            if (rxLen > 0)
            {
                // one, that doesn't fit, goes after the collected ones, starting a new batch
                if (count > 0 && length + UdpBatch.LengthPrefix + rxLen > maxBatchBytes)
                {
                    ForwardToTetronet(session, batch, length, count);
                    batch.AsSpan(length + UdpBatch.LengthPrefix, rxLen).CopyTo(batch.AsSpan(UdpBatch.LengthPrefix));
                    length = count = 0;
                }
                BinaryPrimitives.WriteUInt16BigEndian(batch.AsSpan(length), (ushort)rxLen);
                length += UdpBatch.LengthPrefix + rxLen;
                count++;
            }

            if (count > 0 && !more && session.PeerTakesBatches && length < maxBatchBytes)
            {
                // this thread reads faster, than datagrams come, so few wait at a time: giving the core to the threads, that
                // wait for it (the modem's sender, the other direction), lets more come meanwhile (x2-3 -> x10-20 datagrams
                // per packet on one core). With no thread waiting it returns at once, so an idle bridge doesn't delay anything
                Thread.Yield();
                try
                {
                    more = session.Client.Client.Available > 0;
                }
                catch
                {
                    // closed meanwhile: the collected datagrams go, the next Receive ends the loop
                    more = false;
                }
            }
            // the datagrams already waiting join the batch, while there is room; when none is waiting, the batch goes at once
            if (count > 0 && !(more && length < maxBatchBytes))
            {
                ForwardToTetronet(session, batch, length, count);
                length = count = 0;
            }
        }
    }
    finally
    {
        CleanupUdpConnection(session, sendReset: true);
    }
}

void CleanupUdpConnection(UdpSession session, bool sendReset)
{
    // Reader loop, timer and udp_reset can all race here; only the first one proceeds
    if (!udpSessions.TryRemove(new KeyValuePair<uint, UdpSession>(session.ConnectionId, session))) return;

    try { session.Client.Close(); } catch { }

    Console.WriteLine($"[INFO]: Connection {session.ConnectionId} cleaned up");
    if (sendReset)
    {
        sender.SendControl([0x00], session.PeerAddress, "udp_reset", session.ConnectionId);
    }
}

// Timeout cleanup for UDP connections
_ = Task.Run(async () =>
{
    while (true)
    {
        await Task.Delay(30000);

        foreach (var kv in udpSessions)
        {
            bool dead;
            try
            {
                Socket socket = kv.Value.Client.Client;
                if (socket == null || !socket.IsBound)
                {
                    Console.WriteLine("[WARNING]: Detected dead UDP client. This client is going to be deleted.");
                    Console.WriteLine("           ClientID: " + kv.Key);
                    dead = true;
                }
                else
                {
                    dead = socket.Poll(0, SelectMode.SelectError);
                    if (dead) Console.WriteLine($"[WARNING]: UDP client {kv.Key} has error state");
                }
            }
            catch (Exception e)
            {
                Console.WriteLine($"[ERROR]: Connection had a fatal failure: {e}");
                dead = true;
            }

            if (dead)
            {
                Console.WriteLine($"[INFO]: Connection {kv.Key} detected as dead, cleaning up");
                CleanupUdpConnection(kv.Value, sendReset: true);
            }
        }

        // the LowLatency modem drops packets silently, when its line can't keep up (DropPacketsWhenOverloaded): shown here, so an overload is seen
        string modemDropped = modem is LowLatencyPhysicalModem llModem ? $", dropped by the modem: {llModem.LocallyDroppedPacketsCounter}" : "";
        if (verbose) Console.WriteLine($"[STATUS]: {udpSessions.Count} UDP clients, queued to Tetronet: {sender.QueuedData}, dropped: {sender.DroppedData}{modemDropped}");
    }
});



Console.WriteLine("[STATUS]: Waiting for UDP clients...");
Console.ReadLine();

static class SocketBuffers
{
    /// <summary>
    /// Says so, when the system gave a socket smaller buffers, than asked: Linux cuts them to net.core.rmem_max and
    /// net.core.wmem_max (about 208 KB by default) without an error, and then a burst overflows them and is lost.
    /// The UDP lines of ModemAPI ask for 16 MB, so the same limit cuts them.
    /// </summary>
    public static void WarnIfLimited(Socket socket, int requested)
    {
        try
        {
            // Linux reports twice the size it uses, so a full size reads back as at least the requested one
            if (socket.ReceiveBufferSize < requested || socket.SendBufferSize < requested)
            {
                Console.WriteLine($"[WARNING]: The system limited the UDP buffers to {socket.ReceiveBufferSize / 1024} KB / {socket.SendBufferSize / 1024} KB instead of {requested / 1024} KB, so bursts get lost.");
                Console.WriteLine("           On Linux: sudo sysctl -w net.core.rmem_max=16777216 net.core.wmem_max=16777216 (and the same in /etc/sysctl.d/ to keep it after a reboot)");
            }
        }
        catch (SocketException)
        {
        }
    }
}

sealed class UdpSession(uint connectionId, UdpClient client, Address peerAddress, bool peerTakesBatches)
{
    public uint ConnectionId { get; } = connectionId;
    public UdpClient Client { get; } = client;
    /// <summary>Tetronet address that opened this connection.</summary>
    public Address PeerAddress { get; } = peerAddress;
    /// <summary>The other bridge offered batches in udp_connect: it takes udp_batch packets of this connection.</summary>
    public bool PeerTakesBatches { get; } = peerTakesBatches;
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

/// <summary>
/// Serializes every transmission into the modem from one background task.
/// Control packets (pong/reset) are never dropped and go out first;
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
    /// Only for modems that serialize concurrent transmissions themselves (RAWWS VirtualModem, LowLatencyPhysicalModem),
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

    public void SendData(byte[] bytes, Address address, string queryType, uint connectionId)
    {
        if (directData)
        {
            // saves waking the sender thread for every datagram
            try
            {
                modem.LowLevelTransmit(bytes, address, queryType, connectionId);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[ERROR]: Transmit failed ({queryType}, conn {connectionId}): {ex.Message}");
            }
            return;
        }
        // with DropOldest a dropped item leaves a spare permit; Run just finds nothing and waits again
        if (data.Writer.TryWrite(new(bytes, address, queryType, connectionId))) itemsAvailable.Release();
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
                if (verbose && item.QueryType == "udp") Console.WriteLine($"[EVENT]: Transmitted UDP datagram of {item.Data.Length} bytes from {item.ConnectionId} to Tetronet");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[ERROR]: Transmit failed ({item.QueryType}, conn {item.ConnectionId}): {ex.Message}");
            }
        }
    }
}
