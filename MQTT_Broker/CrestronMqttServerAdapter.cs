// CrestronMqttServerAdapter.cs
// Bridges Crestron's TCPServer (firewall-friendly) to MQTTnet's IMqttServerAdapter.
// Supports both raw MQTT/TCP clients AND MQTT-over-WebSocket clients on the same port.
//
// Architecture:
//   CrestronMqttServerAdapter  implements IMqttServerAdapter
//     └─ owns one TCPServer on the configured port
//     └─ OnClientConnected: creates CrestronMqttChannel, peeks first chunk
//          • if first bytes = "GET " → WebSocket path:
//              perform HTTP 101 upgrade, wrap in WebSocketMqttChannel
//          • otherwise            → raw MQTT path:
//              hand raw bytes straight to MQTTnet
//     └─ session thread blocks on ClientHandler(adapter).Wait()
//
//   CrestronMqttChannel  implements IMqttChannel  (raw TCP)
//     └─ receive: ReceiveDataAsync → BlockingCollection<byte[]> → ReadAsync
//     └─ send:    WriteAsync → TCPServer.SendData
//
//   WebSocketMqttChannel  implements IMqttChannel  (WS framing over CrestronMqttChannel)
//     └─ ReadAsync:  strips RFC 6455 frames, returns payload bytes to MQTTnet
//     └─ WriteAsync: wraps MQTT bytes in a binary WS frame, delegates to inner channel

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Crestron.SimplSharp;
using Crestron.SimplSharp.CrestronSockets;
using MQTTnet.Adapter;
using MQTTnet.Channel;
using MQTTnet.Diagnostics;
using MQTTnet.Formatter;
using MQTTnet.Server;

namespace MqttBridgeModule
{
    // ── Custom Crestron TCP Server Adapter ────────────────────────────────────

    public sealed class CrestronMqttServerAdapter : IMqttServerAdapter
    {
        private TCPServer _tcpServer;

        private const int MaxClients = 10;
        private const int BufferSize = 65536;

        private readonly Dictionary<uint, CrestronMqttChannel> _channels
            = new Dictionary<uint, CrestronMqttChannel>();
        private readonly object _channelLock = new object();

        private IMqttNetLogger _logger;
        private bool _running;

        public Func<IMqttChannelAdapter, Task> ClientHandler { get; set; }

        public Task StartAsync(MqttServerOptions options, IMqttNetLogger logger)
        {
            _logger = logger ?? new MqttNetNullLogger();

            int port = 1883;
            if (options?.DefaultEndpointOptions != null)
                port = options.DefaultEndpointOptions.Port;

            ErrorLog.Notice("CrestronMqttServerAdapter: Starting TCPServer on port {0} ...", port);

            _tcpServer = new TCPServer(
                "0.0.0.0", port, BufferSize,
                EthernetAdapterType.EthernetLANAdapter, MaxClients);

            _tcpServer.SocketStatusChange += OnSocketStatusChange;
            _running = true;

            var result = _tcpServer.WaitForConnectionsAlways(OnClientConnected);
            if (result != SocketErrorCodes.SOCKET_OK &&
                result != SocketErrorCodes.SOCKET_OPERATION_PENDING)
                ErrorLog.Error("CrestronMqttServerAdapter: WaitForConnectionsAlways returned {0}", result);
            else
                ErrorLog.Notice("CrestronMqttServerAdapter: TCPServer listening on port {0}.", port);

            return Task.CompletedTask;
        }

        public void Dispose() { StopAsync().Wait(); }

        public Task StopAsync()
        {
            _running = false;
            ErrorLog.Notice("CrestronMqttServerAdapter: Stopping TCPServer ...");
            lock (_channelLock)
            {
                foreach (var ch in _channels.Values) ch.Close();
                _channels.Clear();
            }
            if (_tcpServer != null)
            {
                _tcpServer.SocketStatusChange -= OnSocketStatusChange;
                _tcpServer.DisconnectAll();
                _tcpServer.Stop();
                _tcpServer = null;
            }
            ErrorLog.Notice("CrestronMqttServerAdapter: TCPServer stopped.");
            return Task.CompletedTask;
        }

        // ── Accept callback ───────────────────────────────────────────────────

        private void OnClientConnected(TCPServer server, uint clientIndex)
        {
            if (!_running || ClientHandler == null || clientIndex == 0) return;

            var remoteIp = server.GetAddressServerAcceptedConnectionFromForSpecificClient(clientIndex)
                           ?? "unknown";
            ErrorLog.Notice("CrestronMqttServerAdapter: TCP client accepted — index={0} from={1}",
                clientIndex, remoteIp);

            var channel = new CrestronMqttChannel(server, clientIndex, remoteIp);
            lock (_channelLock) _channels[clientIndex] = channel;

            channel.StartReceiving();

            var capturedIndex   = clientIndex;
            var capturedChannel = channel;
            var capturedLogger  = _logger;
            var capturedHandler = ClientHandler;

            var sessionThread = new Thread(() =>
            {
                try
                {
                    // ── Take the first chunk to detect WebSocket vs raw MQTT ─────
                    // Destructively remove it from the queue (reinsert=false).
                    // • WebSocket path: the HTTP request must NOT re-enter the queue —
                    //   the WS layer reads only post-handshake binary frames.
                    // • Raw MQTT path: we reinsert it below so ReadAsync sees it first.
                    byte[] firstChunk = null;
                    bool   gotFirst   = false;
                    try
                    {
                        gotFirst = capturedChannel.PeekFirstChunk(out firstChunk,
                            timeoutMs: 5000, reinsert: false);
                    }
                    catch (Exception ex)
                    {
                        ErrorLog.Warn("CrestronMqttServerAdapter: peek failed for client {0}: {1}",
                            capturedIndex, ex.Message);
                    }

                    if (!gotFirst || firstChunk == null || firstChunk.Length == 0)
                    {
                        ErrorLog.Warn("CrestronMqttServerAdapter: no data from client {0} — closing.",
                            capturedIndex);
                        return;
                    }

                    // Detect WebSocket: HTTP upgrade starts "GET "
                    bool isWebSocket = firstChunk.Length >= 4
                        && firstChunk[0] == 0x47   // G
                        && firstChunk[1] == 0x45   // E
                        && firstChunk[2] == 0x54   // T
                        && firstChunk[3] == 0x20;  // space

                    IMqttChannel mqttChannel;

                    if (isWebSocket)
                    {
                        ErrorLog.Notice("CrestronMqttServerAdapter: client {0} — WebSocket upgrade detected.",
                            capturedIndex);

                        // firstChunk is the HTTP request, already removed from queue.
                        // Perform RFC 6455 handshake and wrap the channel.
                        var wsChannel = new WebSocketMqttChannel(capturedChannel, remoteIp);
                        bool upgraded = wsChannel.PerformHandshake(firstChunk);
                        if (!upgraded)
                        {
                            ErrorLog.Error("CrestronMqttServerAdapter: WebSocket handshake failed for client {0}.",
                                capturedIndex);
                            return;
                        }
                        ErrorLog.Notice("CrestronMqttServerAdapter: client {0} — WebSocket handshake OK.",
                            capturedIndex);
                        mqttChannel = wsChannel;
                    }
                    else
                    {
                        ErrorLog.Notice("CrestronMqttServerAdapter: client {0} — raw MQTT (first byte 0x{1:X2}).",
                            capturedIndex, firstChunk[0]);
                        // Raw MQTT: reinsert the first chunk so ReadAsync delivers it to MQTTnet.
                        try { capturedChannel.ReinsertChunk(firstChunk); } catch { }
                        mqttChannel = capturedChannel;
                    }

                    var formatter = new MqttPacketFormatterAdapter(new MqttBufferWriter(4096, 65535));
                    var adapter   = new MqttChannelAdapter(mqttChannel, formatter, capturedLogger);

                    capturedHandler(adapter).Wait();
                }
                catch (AggregateException aex)
                {
                    var inner = aex.InnerException ?? aex;
                    ErrorLog.Warn("CrestronMqttServerAdapter: Session ended for client {0}: {1}",
                        capturedIndex, inner.Message);
                }
                catch (Exception ex)
                {
                    ErrorLog.Warn("CrestronMqttServerAdapter: Session ended for client {0}: {1}",
                        capturedIndex, ex.Message);
                }
                finally
                {
                    lock (_channelLock) _channels.Remove(capturedIndex);
                    capturedChannel.Close();
                    ErrorLog.Notice("CrestronMqttServerAdapter: Session thread exiting for client {0}.",
                        capturedIndex);
                }
            });
            sessionThread.IsBackground = true;
            sessionThread.Name = string.Format("MqttSession-{0}", clientIndex);
            sessionThread.Start();
        }

        private void OnSocketStatusChange(TCPServer server, uint clientIndex, SocketStatus status)
        {
            ErrorLog.Notice("CrestronMqttServerAdapter: SocketStatus client={0} status={1}",
                clientIndex, status);

            if (status == SocketStatus.SOCKET_STATUS_NO_CONNECT ||
                status == SocketStatus.SOCKET_STATUS_BROKEN_REMOTELY ||
                status == SocketStatus.SOCKET_STATUS_BROKEN_LOCALLY)
            {
                CrestronMqttChannel ch;
                lock (_channelLock)
                {
                    if (!_channels.TryGetValue(clientIndex, out ch)) return;
                }
                ch.SignalDisconnected();
            }
        }
    }

    // ── Raw TCP channel ───────────────────────────────────────────────────────

    public sealed class CrestronMqttChannel : IMqttChannel
    {
        private readonly TCPServer _server;
        private readonly uint      _clientIndex;
        private readonly string    _endpoint;

        private readonly BlockingCollection<byte[]> _receiveQueue
            = new BlockingCollection<byte[]>(256);

        // Current chunk being drained by ReadAsync
        private byte[] _currentChunk;
        private int    _currentOffset;

        private volatile bool _closed;

        public CrestronMqttChannel(TCPServer server, uint clientIndex, string endpoint)
        {
            _server      = server;
            _clientIndex = clientIndex;
            _endpoint    = endpoint;
        }

        public string            Endpoint           => _endpoint;
        public bool              IsSecureConnection => false;
        public X509Certificate2  ClientCertificate  => null;

        public Task ConnectAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task DisconnectAsync(CancellationToken cancellationToken)
        {
            Close();
            return Task.CompletedTask;
        }

        // ── Peek: used by session thread to detect protocol before MQTTnet ───

        /// <summary>
        /// Waits up to <paramref name="timeoutMs"/> ms for the first chunk and returns it.
        /// <para>
        /// If <paramref name="reinsert"/> is true (raw MQTT path), the chunk is put back
        /// into the queue so that <see cref="ReadAsync"/> can consume it normally.
        /// </para>
        /// <para>
        /// If <paramref name="reinsert"/> is false (WebSocket path), the chunk is consumed
        /// destructively — the HTTP upgrade request must NOT re-enter the queue because the
        /// WS channel reads only post-handshake binary frames via <see cref="ReadAsync"/>.
        /// </para>
        /// </summary>
        public bool PeekFirstChunk(out byte[] chunk, int timeoutMs, bool reinsert = true)
        {
            chunk = null;
            byte[] taken = null;
            bool got = false;

            try
            {
                got = _receiveQueue.TryTake(out taken, timeoutMs);
            }
            catch (OperationCanceledException) { return false; }
            catch (InvalidOperationException)  { return false; }

            if (!got || taken == null) return false;

            chunk = taken;

            if (reinsert)
            {
                // Raw MQTT: put the chunk back so ReadAsync sees it as the first bytes.
                try { _receiveQueue.TryAdd(taken); } catch { }
            }
            // WebSocket: do NOT reinsert — the HTTP request is now fully consumed.
            // The WS framing layer will read only subsequent post-handshake TCP data.

            return true;
        }

        /// <summary>
        /// Re-inserts a previously taken chunk back at the front of the receive queue.
        /// Used by the raw MQTT path so the first chunk is not lost.
        /// </summary>
        public void ReinsertChunk(byte[] chunk)
        {
            if (chunk == null || chunk.Length == 0) return;
            try { _receiveQueue.TryAdd(chunk); } catch { }
        }

        // ── ReadDirect — synchronous read, no nested Task.Run ────────────────
        //
        // Used by WebSocketMqttChannel.ReadExactly which is already running inside
        // a Task.Run. Calling ReadAsync (which also does Task.Run) from there causes
        // a thread-pool deadlock on the 4-Series' small pool.
        // ReadDirect contains the same blocking-queue logic but runs inline.

        public int ReadDirect(byte[] buffer, int offset, int count,
                              CancellationToken cancellationToken)
        {
            int totalRead = 0;

            while (totalRead < count && !cancellationToken.IsCancellationRequested)
            {
                if (_currentChunk != null && _currentOffset < _currentChunk.Length)
                {
                    int available = _currentChunk.Length - _currentOffset;
                    int toCopy    = Math.Min(available, count - totalRead);
                    Array.Copy(_currentChunk, _currentOffset,
                               buffer, offset + totalRead, toCopy);
                    _currentOffset += toCopy;
                    totalRead      += toCopy;

                    if (_currentOffset >= _currentChunk.Length)
                    {
                        _currentChunk  = null;
                        _currentOffset = 0;
                    }

                    if (totalRead > 0) return totalRead;
                }

                byte[] nextChunk;
                bool   got = false;
                try
                {
                    got = _receiveQueue.TryTake(out nextChunk, 50, cancellationToken);
                }
                catch (OperationCanceledException) { break; }
                catch (InvalidOperationException)  { break; }

                if (got && nextChunk != null)
                {
                    _currentChunk  = nextChunk;
                    _currentOffset = 0;
                    continue;
                }

                if (_receiveQueue.IsCompleted && _receiveQueue.Count == 0 && _currentChunk == null)
                    return 0; // EOF
            }

            return totalRead;
        }

        // ── IMqttChannel.ReadAsync ────────────────────────────────────────────

        public Task<int> ReadAsync(byte[] buffer, int offset, int count,
                                   CancellationToken cancellationToken)
        {
            if (_closed && _receiveQueue.Count == 0 && _currentChunk == null)
                return Task.FromResult(0);

            var capturedBuffer = buffer;
            var capturedOffset = offset;
            var capturedCount  = count;

            return Task.Run(() =>
            {
                int totalRead = 0;

                while (totalRead < capturedCount && !cancellationToken.IsCancellationRequested)
                {
                    if (_currentChunk != null && _currentOffset < _currentChunk.Length)
                    {
                        int available = _currentChunk.Length - _currentOffset;
                        int toCopy    = Math.Min(available, capturedCount - totalRead);
                        Array.Copy(_currentChunk, _currentOffset,
                                   capturedBuffer, capturedOffset + totalRead, toCopy);
                        _currentOffset += toCopy;
                        totalRead      += toCopy;

                        if (_currentOffset >= _currentChunk.Length)
                        {
                            _currentChunk  = null;
                            _currentOffset = 0;
                        }

                        if (totalRead > 0) return totalRead;
                    }

                    byte[] nextChunk;
                    bool   got = false;
                    try
                    {
                        got = _receiveQueue.TryTake(out nextChunk, 50, cancellationToken);
                    }
                    catch (OperationCanceledException) { break; }
                    catch (InvalidOperationException)  { break; }

                    if (got && nextChunk != null)
                    {
                        _currentChunk  = nextChunk;
                        _currentOffset = 0;
                        continue;
                    }

                    if (_receiveQueue.IsCompleted && _receiveQueue.Count == 0 && _currentChunk == null)
                        break;
                }

                return totalRead;
            }, cancellationToken);
        }

        // ── IMqttChannel.WriteAsync ───────────────────────────────────────────

        public Task WriteAsync(ArraySegment<byte> buffer, bool isEndOfPacket,
                               CancellationToken cancellationToken)
        {
            if (_closed || cancellationToken.IsCancellationRequested) return Task.CompletedTask;
            try
            {
                byte[] data;
                if (buffer.Offset == 0 && buffer.Count == buffer.Array.Length)
                    data = buffer.Array;
                else
                {
                    data = new byte[buffer.Count];
                    Array.Copy(buffer.Array, buffer.Offset, data, 0, buffer.Count);
                }

                var result = _server.SendData(_clientIndex, data, data.Length);
                if (result != SocketErrorCodes.SOCKET_OK &&
                    result != SocketErrorCodes.SOCKET_OPERATION_PENDING)
                    ErrorLog.Warn("CrestronMqttChannel.WriteAsync: SendData client={0} result={1}",
                        _clientIndex, result);
            }
            catch (Exception ex)
            {
                ErrorLog.Error("CrestronMqttChannel.WriteAsync client={0}: {1}", _clientIndex, ex.Message);
            }
            return Task.CompletedTask;
        }

        // ── Receive pump ──────────────────────────────────────────────────────

        public void StartReceiving()
        {
            if (_closed) return;
            _server.ReceiveDataAsync(_clientIndex, OnDataReceived);
        }

        private void OnDataReceived(TCPServer server, uint clientIndex, int bytesReceived)
        {
            if (bytesReceived <= 0)
            {
                ErrorLog.Notice("CrestronMqttChannel.OnDataReceived client={0}: EOF — remote closed.", clientIndex);
                SignalDisconnected();
                return;
            }

            if (_closed)
            {
                ErrorLog.Warn("CrestronMqttChannel.OnDataReceived client={0}: {1} bytes arrived but channel closed — discarding.",
                    clientIndex, bytesReceived);
                return;
            }

            ErrorLog.Notice("CrestronMqttChannel.OnDataReceived client={0}: {1} bytes received.", clientIndex, bytesReceived);

            try
            {
                var raw   = server.GetIncomingDataBufferForSpecificClient(clientIndex);
                var chunk = new byte[bytesReceived];
                Array.Copy(raw, 0, chunk, 0, bytesReceived);
                if (!_receiveQueue.TryAdd(chunk))
                    ErrorLog.Warn("CrestronMqttChannel.OnDataReceived client={0}: queue full — {1} bytes dropped.",
                        clientIndex, bytesReceived);
            }
            catch (Exception ex)
            {
                ErrorLog.Error("CrestronMqttChannel.OnDataReceived client={0}: {1}", clientIndex, ex.Message);
            }

            if (!_closed)
                server.ReceiveDataAsync(clientIndex, OnDataReceived);
        }

        // ── Cleanup ───────────────────────────────────────────────────────────

        public void SignalDisconnected()
        {
            try { _receiveQueue.CompleteAdding(); } catch { }
        }

        public void Close()
        {
            if (_closed) return;
            _closed = true;
            try { _receiveQueue.CompleteAdding(); } catch { }
            try
            {
                if (_server.GetServerSocketStatusForSpecificClient(_clientIndex)
                    == SocketStatus.SOCKET_STATUS_CONNECTED)
                    _server.Disconnect(_clientIndex);
            }
            catch { }
        }

        public void Dispose() { Close(); }
    }

    // ── WebSocket framing channel (RFC 6455 MQTT-over-WebSocket) ─────────────
    //
    // Sits between the raw CrestronMqttChannel and MQTTnet.
    //   ReadAsync  — reads WS frames from the inner channel, unmasks payload, returns MQTT bytes.
    //   WriteAsync — wraps MQTT bytes in a WS binary frame (server→client, no masking), sends via inner channel.
    //   PerformHandshake — consumes the HTTP upgrade request and sends the 101 response.

    internal sealed class WebSocketMqttChannel : IMqttChannel
    {
        private readonly CrestronMqttChannel _inner;
        private readonly string              _endpoint;

        // Leftover decoded payload bytes across multiple ReadAsync calls
        private byte[] _payloadBuffer;
        private int    _payloadOffset;

        public WebSocketMqttChannel(CrestronMqttChannel inner, string endpoint)
        {
            _inner    = inner;
            _endpoint = endpoint;
        }

        public string            Endpoint           => _endpoint;
        public bool              IsSecureConnection => false;
        public X509Certificate2  ClientCertificate  => null;

        public Task ConnectAsync(CancellationToken cancellationToken)    => Task.CompletedTask;
        public Task DisconnectAsync(CancellationToken cancellationToken) { _inner.Close(); return Task.CompletedTask; }
        public void Dispose() { _inner.Close(); }

        // ── WebSocket Handshake ───────────────────────────────────────────────

        /// <summary>
        /// Parses the HTTP GET request in <paramref name="httpRequest"/>,
        /// computes the Sec-WebSocket-Accept header, and sends the 101 Switching Protocols
        /// response back to the client via the inner channel.
        /// Returns true on success.
        /// </summary>
        public bool PerformHandshake(byte[] httpRequest)
        {
            try
            {
                string request = Encoding.ASCII.GetString(httpRequest);
                ErrorLog.Notice("WebSocketMqttChannel: HTTP request received ({0} bytes).", httpRequest.Length);

                // Extract Sec-WebSocket-Key
                string wsKey = null;
                foreach (var line in request.Split(new[] { "\r\n" }, StringSplitOptions.None))
                {
                    if (line.StartsWith("Sec-WebSocket-Key:", StringComparison.OrdinalIgnoreCase))
                    {
                        wsKey = line.Substring("Sec-WebSocket-Key:".Length).Trim();
                        break;
                    }
                }

                if (string.IsNullOrEmpty(wsKey))
                {
                    ErrorLog.Error("WebSocketMqttChannel: Sec-WebSocket-Key header not found.");
                    return false;
                }

                // RFC 6455 §4.2.2: accept = Base64(SHA1(key + magic))
                const string magic  = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
                string       concat = wsKey + magic;
                byte[]       sha1   = SHA1.Create().ComputeHash(Encoding.ASCII.GetBytes(concat));
                string       accept = Convert.ToBase64String(sha1);

                // Build 101 response — must include Upgrade, Connection, Sec-WebSocket-Accept.
                // Include Sec-WebSocket-Protocol: mqtt so the client knows we speak MQTT.
                var response = new StringBuilder();
                response.Append("HTTP/1.1 101 Switching Protocols\r\n");
                response.Append("Upgrade: websocket\r\n");
                response.Append("Connection: Upgrade\r\n");
                response.AppendFormat("Sec-WebSocket-Accept: {0}\r\n", accept);
                response.Append("Sec-WebSocket-Protocol: mqtt\r\n");
                response.Append("\r\n");

                byte[] responseBytes = Encoding.ASCII.GetBytes(response.ToString());
                var    seg           = new ArraySegment<byte>(responseBytes);
                _inner.WriteAsync(seg, true, CancellationToken.None).Wait();

                ErrorLog.Notice("WebSocketMqttChannel: 101 Switching Protocols sent (accept={0}).", accept);
                return true;
            }
            catch (Exception ex)
            {
                ErrorLog.Error("WebSocketMqttChannel.PerformHandshake: {0}", ex.Message);
                return false;
            }
        }

        // ── ReadAsync — decode WS frames, return MQTT payload ─────────────────

        public Task<int> ReadAsync(byte[] buffer, int offset, int count,
                                   CancellationToken cancellationToken)
        {
            var capturedBuffer = buffer;
            var capturedOffset = offset;
            var capturedCount  = count;

            return Task.Run(() =>
            {
                int totalRead = 0;

                while (totalRead < capturedCount && !cancellationToken.IsCancellationRequested)
                {
                    // ── Serve from leftover decoded payload first ──────────────
                    if (_payloadBuffer != null && _payloadOffset < _payloadBuffer.Length)
                    {
                        int available = _payloadBuffer.Length - _payloadOffset;
                        int toCopy    = Math.Min(available, capturedCount - totalRead);
                        Array.Copy(_payloadBuffer, _payloadOffset,
                                   capturedBuffer, capturedOffset + totalRead, toCopy);
                        _payloadOffset += toCopy;
                        totalRead      += toCopy;

                        if (_payloadOffset >= _payloadBuffer.Length)
                        {
                            _payloadBuffer = null;
                            _payloadOffset = 0;
                        }

                        if (totalRead > 0) return totalRead;
                    }

                    // ── Read and decode the next WS frame ─────────────────────
                    byte[] payload = ReadNextWsFrame(cancellationToken);
                    if (payload == null || payload.Length == 0)
                    {
                        // EOF or close frame
                        break;
                    }

                    _payloadBuffer = payload;
                    _payloadOffset = 0;
                    // Loop back to serve from _payloadBuffer
                }

                return totalRead;
            }, cancellationToken);
        }

        /// <summary>
        /// Reads exactly one WebSocket frame from the inner channel.
        /// Handles multi-fragment messages by accumulating continuation frames.
        /// Returns the unmasked payload, or null on EOF/close.
        /// </summary>
        private byte[] ReadNextWsFrame(CancellationToken cancellationToken)
        {
            var accum = new System.IO.MemoryStream();

            while (true)
            {
                // ── Read 2-byte frame header ──────────────────────────────────
                byte[] header = ReadExactly(2, cancellationToken);
                if (header == null) return null;

                bool   fin    = (header[0] & 0x80) != 0;
                int    opcode = header[0] & 0x0F;
                bool   masked = (header[1] & 0x80) != 0;
                long   payLen = header[1] & 0x7F;

                // ── Extended payload length ───────────────────────────────────
                if (payLen == 126)
                {
                    byte[] ext = ReadExactly(2, cancellationToken);
                    if (ext == null) return null;
                    payLen = (ext[0] << 8) | ext[1];
                }
                else if (payLen == 127)
                {
                    byte[] ext = ReadExactly(8, cancellationToken);
                    if (ext == null) return null;
                    payLen = 0;
                    for (int i = 0; i < 8; i++) payLen = (payLen << 8) | ext[i];
                }

                // ── Masking key (clients MUST mask; server MUST NOT) ──────────
                byte[] maskKey = null;
                if (masked)
                {
                    maskKey = ReadExactly(4, cancellationToken);
                    if (maskKey == null) return null;
                }

                // ── Payload ───────────────────────────────────────────────────
                byte[] payload = null;
                if (payLen > 0)
                {
                    payload = ReadExactly((int)payLen, cancellationToken);
                    if (payload == null) return null;

                    if (masked && maskKey != null)
                        for (int i = 0; i < payload.Length; i++)
                            payload[i] ^= maskKey[i % 4];
                }
                else
                {
                    payload = new byte[0];
                }

                // ── Handle opcode ─────────────────────────────────────────────
                switch (opcode)
                {
                    case 0x0: // continuation
                    case 0x2: // binary (MQTT-over-WS uses binary frames)
                        if (payload.Length > 0) accum.Write(payload, 0, payload.Length);
                        if (fin) return accum.ToArray();
                        break; // not fin — accumulate next fragment

                    case 0x1: // text — should not happen for MQTT, treat as binary
                        if (payload.Length > 0) accum.Write(payload, 0, payload.Length);
                        if (fin) return accum.ToArray();
                        break;

                    case 0x8: // close
                        ErrorLog.Notice("WebSocketMqttChannel: Close frame received.");
                        // Send close echo
                        SendWsFrame(0x8, new byte[0]);
                        return null;

                    case 0x9: // ping
                        ErrorLog.Notice("WebSocketMqttChannel: Ping frame — sending Pong.");
                        SendWsFrame(0xA, payload); // pong with same payload
                        // Don't break outer while — keep reading
                        break;

                    case 0xA: // pong — ignore
                        break;

                    default:
                        ErrorLog.Warn("WebSocketMqttChannel: Unknown opcode 0x{0:X} — ignoring frame.", opcode);
                        break;
                }
            }
        }

        /// <summary>
        /// Reads exactly <paramref name="count"/> bytes directly from the inner channel's
        /// receive queue, without spawning a nested Task.Run.
        /// Must only be called from within a Task.Run context (i.e. from ReadNextWsFrame,
        /// which is called from WebSocketMqttChannel.ReadAsync's Task.Run lambda).
        /// </summary>
        private byte[] ReadExactly(int count, CancellationToken cancellationToken)
        {
            var result = new byte[count];
            int got    = 0;

            while (got < count && !cancellationToken.IsCancellationRequested)
            {
                // Drain from whatever the inner channel already has buffered in its
                // current chunk first — no new Task.Run, no .Result deadlock.
                int n = _inner.ReadDirect(result, got, count - got, cancellationToken);
                if (n <= 0) return null; // EOF
                got += n;
            }

            return cancellationToken.IsCancellationRequested ? null : result;
        }

        // ── WriteAsync — wrap MQTT bytes in a WS binary frame ─────────────────

        public Task WriteAsync(ArraySegment<byte> buffer, bool isEndOfPacket,
                               CancellationToken cancellationToken)
        {
            if (cancellationToken.IsCancellationRequested) return Task.CompletedTask;

            // Extract the bytes to send
            byte[] payload;
            if (buffer.Offset == 0 && buffer.Count == buffer.Array.Length)
                payload = buffer.Array;
            else
            {
                payload = new byte[buffer.Count];
                Array.Copy(buffer.Array, buffer.Offset, payload, 0, buffer.Count);
            }

            SendWsFrame(0x2, payload); // opcode 0x2 = binary
            return Task.CompletedTask;
        }

        /// <summary>
        /// Builds and sends a single, unmasked WebSocket frame (server→client direction).
        /// </summary>
        private void SendWsFrame(byte opcode, byte[] payload)
        {
            int     len    = payload?.Length ?? 0;
            byte[]  frame;
            int     headerLen;

            if (len <= 125)
            {
                headerLen = 2;
                frame = new byte[headerLen + len];
                frame[0] = (byte)(0x80 | opcode); // FIN=1
                frame[1] = (byte)len;              // no mask bit (server→client)
            }
            else if (len <= 65535)
            {
                headerLen = 4;
                frame = new byte[headerLen + len];
                frame[0] = (byte)(0x80 | opcode);
                frame[1] = 126;
                frame[2] = (byte)(len >> 8);
                frame[3] = (byte)(len & 0xFF);
            }
            else
            {
                headerLen = 10;
                frame = new byte[headerLen + len];
                frame[0] = (byte)(0x80 | opcode);
                frame[1] = 127;
                long l = len;
                for (int i = 9; i >= 2; i--) { frame[i] = (byte)(l & 0xFF); l >>= 8; }
            }

            if (len > 0 && payload != null)
                Array.Copy(payload, 0, frame, headerLen, len);

            _inner.WriteAsync(new ArraySegment<byte>(frame), true, CancellationToken.None).Wait();
        }
    }
}
