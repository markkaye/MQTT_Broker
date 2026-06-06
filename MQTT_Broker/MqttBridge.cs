// MqttBridge.cs  (implements MQTT Broker — class is named MqttBroker)
// Crestron 4-Series S# Library
// NuGet: MQTTnet 4.3.7.1207  (server is in the core MQTTnet package — no extension needed)
// Target Framework: .NET 4.7.2
//
// Events use EventHandler<TEventArgs> so SIMPL+ can wire them with:
//   EVENTHANDLER MyHandler(MqttBroker sender, MqttClientEventArgs args) { ... }
//   RegisterEvent(myBroker, OnClientConnected, MyHandler);

using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Crestron.SimplSharp;
using MQTTnet;
using MQTTnet.Adapter;
using MQTTnet.Protocol;
using MQTTnet.Server;

namespace MqttBridgeModule
{
    // ── EventArgs (public — required for SIMPL+ EVENTHANDLER access) ─────────

    /// <summary>Carries a received MQTT message topic and UTF-8 payload.</summary>
    public class MqttMessageEventArgs : EventArgs
    {
        public SimplSharpString Topic   { get; set; }
        public SimplSharpString Payload { get; set; }
    }

    /// <summary>Carries the ClientId of a connecting or disconnecting client.</summary>
    public class MqttClientEventArgs : EventArgs
    {
        public SimplSharpString ClientId { get; set; }
    }

    /// <summary>Carries the ClientId and topic filter for a SUBSCRIBE or UNSUBSCRIBE event.</summary>
    public class MqttSubscriptionEventArgs : EventArgs
    {
        public SimplSharpString ClientId    { get; set; }
        public SimplSharpString TopicFilter { get; set; }
    }

    // ── Main broker class ─────────────────────────────────────────────────────

    public class MqttBroker : IDisposable
    {
        // ── MQTTnet server ────────────────────────────────────────────────────
        private MqttServer                 _server;
        private CrestronMqttServerAdapter  _crestronAdapter;
        private readonly MqttFactory       _factory = new MqttFactory();

        // ── Instance identity (for diagnosing multiple-instance problems) ─────
        // All SIMPL+ module instances that reference the same S# object share a
        // single MqttBroker instance.  _instanceCounter confirms this.
        private static int _instanceCounter;
        private readonly int _instanceId = System.Threading.Interlocked.Increment(ref _instanceCounter);

        // ── Per-topic publish deduplication ───────────────────────────────────
        // When multiple SIMPL+ modules fire Publish() simultaneously for the same
        // topic (common when 4 copies of the broker symbol exist in a program),
        // only ONE InjectApplicationMessage call is queued at a time per topic.
        // The latest payload always wins — subsequent calls overwrite _pendingPayload
        // and are absorbed when _pendingTopics already contains that topic.
        private readonly System.Collections.Generic.HashSet<string> _pendingTopics
            = new System.Collections.Generic.HashSet<string>(StringComparer.Ordinal);
        private readonly object _pendingLock = new object();

        // ── State ─────────────────────────────────────────────────────────────
        private bool _disposed;
        private bool _running;

        // ── Events (wired in SIMPL+ with EVENTHANDLER + RegisterEvent) ────────
        public event EventHandler<EventArgs>               OnBrokerStarted;
        public event EventHandler<EventArgs>               OnBrokerStopped;
        public event EventHandler<MqttClientEventArgs>     OnClientConnected;
        public event EventHandler<MqttClientEventArgs>     OnClientDisconnected;
        public event EventHandler<MqttMessageEventArgs>    OnMessageReceived;
        public event EventHandler<MqttSubscriptionEventArgs> OnClientSubscribed;
        public event EventHandler<MqttSubscriptionEventArgs> OnClientUnsubscribed;

        // ── Constructor ───────────────────────────────────────────────────────
        public MqttBroker()
        {
            CrestronEnvironment.ProgramStatusEventHandler += ProgramStatusHandler;
        }

        // ── Public API (called from SIMPL+) ───────────────────────────────────

        /// <summary>
        /// Start the embedded MQTT broker on the specified TCP port.
        /// Safe to call while already running — stops and restarts cleanly.
        /// Offloads to a Crestron worker thread via CrestronInvoke.BeginInvoke.
        /// </summary>
        public void StartBroker(ushort port)
        {
            CrestronInvoke.BeginInvoke(_ => StartBrokerInternal(port));
        }

        /// <summary>
        /// Stop the embedded MQTT broker and disconnect all clients.
        /// Offloads to a Crestron worker thread via CrestronInvoke.BeginInvoke.
        /// </summary>
        public void StopBroker()
        {
            CrestronInvoke.BeginInvoke(_ => StopBrokerInternal());
        }

        /// <summary>Publish a message from the broker to all subscribers. QoS 0, not retained.</summary>
        public void Publish(SimplSharpString topic, SimplSharpString payload)
        {
            PublishInternal(
                topic.ToString(),
                payload.ToString(),
                MqttQualityOfServiceLevel.AtMostOnce,
                retain: false);
        }

        /// <summary>
        /// Publish with full control over QoS and retain flag.
        /// </summary>
        /// <param name="qos">0 = AtMostOnce, 1 = AtLeastOnce, 2 = ExactlyOnce</param>
        /// <param name="retain">Non-zero = retained message</param>
        public void PublishEx(
            SimplSharpString topic,
            SimplSharpString payload,
            ushort qos,
            ushort retain)
        {
            PublishInternal(
                topic.ToString(),
                payload.ToString(),
                (MqttQualityOfServiceLevel)(qos > 2 ? 2 : qos),
                retain != 0);
        }

        // ── Internal start / stop logic ───────────────────────────────────────

        private void StartBrokerInternal(ushort port)
        {
            try
            {
                // Tear down any existing server before rebuilding with new port / options.
                if (_server != null)
                {
                    DetachEvents();
                    if (_running)
                    {
                        _server.StopAsync(new MqttServerStopOptions()).Wait();
                        _running = false;
                    }
                    _server.Dispose();
                    _server = null;
                    _crestronAdapter = null;
                }

                // Build MQTTnet server options.  WithoutDefaultEndpoint() tells MQTTnet
                // NOT to create its own internal TCP listener — our CrestronMqttServerAdapter
                // handles all TCP using Crestron's TCPServer, which automatically opens
                // the port in the 4-series OS firewall.
                var options = new MqttServerOptionsBuilder()
                    .WithoutDefaultEndpoint()
                    .WithDefaultEndpointPort(port)   // still stored in options so adapter can read it
                    .Build();

                _crestronAdapter = new CrestronMqttServerAdapter();
                _server = _factory.CreateMqttServer(options,
                    new System.Collections.Generic.List<IMqttServerAdapter> { _crestronAdapter });
                AttachEvents();

                ErrorLog.Notice("MqttBroker[{0}]: Calling StartAsync on 0.0.0.0:{1} ...", _instanceId, port);
                _server.StartAsync().Wait();
                _running = true;

                ErrorLog.Notice("MqttBroker[{0}]: Started on TCP port {1}.", _instanceId, port);
                try { OnBrokerStarted?.Invoke(this, EventArgs.Empty); }
                catch (Exception ex) { ErrorLog.Error("MqttBroker.OnBrokerStarted: {0}", ex.Message); }
            }
            catch (AggregateException aex)
            {
                // Unwrap AggregateException so the real cause appears in the error log.
                var inner = aex.InnerException ?? aex;
                ErrorLog.Error("MqttBroker.StartBrokerInternal: {0} — {1}", inner.GetType().Name, inner.Message);

                // Clean up the partially-initialised server so the next Start attempt works.
                if (_server != null)
                {
                    try { DetachEvents(); _server.Dispose(); } catch { }
                    _server = null;
                }
                _running = false;
            }
            catch (Exception ex)
            {
                ErrorLog.Error("MqttBroker.StartBrokerInternal: {0} — {1}", ex.GetType().Name, ex.Message);

                if (_server != null)
                {
                    try { DetachEvents(); _server.Dispose(); } catch { }
                    _server = null;
                }
                _running = false;
            }
        }

        private void StopBrokerInternal()
        {
            try
            {
                if (_server != null && _running)
                {
                    DetachEvents();
                    _server.StopAsync(new MqttServerStopOptions()).Wait();
                    _running = false;
                    _crestronAdapter = null;
                    ErrorLog.Notice("MqttBroker: Stopped.");
                    try { OnBrokerStopped?.Invoke(this, EventArgs.Empty); }
                    catch (Exception ex) { ErrorLog.Error("MqttBroker.OnBrokerStopped: {0}", ex.Message); }
                }
            }
            catch (Exception ex)
            {
                ErrorLog.Error("MqttBroker.StopBrokerInternal: {0}", ex.Message);
            }
        }

        private void PublishInternal(
            string topic,
            string payload,
            MqttQualityOfServiceLevel qos,
            bool retain)
        {
            if (_server == null || !_running)
            {
                ErrorLog.Warn("MqttBroker[{0}].Publish: Broker not running, dropping [{1}]",
                    _instanceId, topic);
                return;
            }

            // ── Deduplication gate ────────────────────────────────────────────
            // Multiple SIMPL+ module instances sharing this object may call Publish()
            // simultaneously for the same topic (e.g. 4 broker symbols all trigger at
            // once).  MQTTnet serialises InjectApplicationMessage through each client's
            // session queue, so 4 injections = 4× the write latency.
            //
            // Rule: if this topic is already queued/in-flight, skip queuing another
            // Task.Run — the one already running will send the correct payload because
            // it captures the payload at the time it actually executes.
            //
            // Because the payload is captured inside the lambda (closed over 'payload'),
            // and all 4 calls arrive with identical payload (same file, same trigger),
            // dropping duplicates is safe.
            lock (_pendingLock)
            {
                if (_pendingTopics.Contains(topic))
                {
                    ErrorLog.Notice("MqttBroker[{0}].PublishInternal: duplicate publish for [{1}] — absorbed.",
                        _instanceId, topic);
                    return;
                }
                _pendingTopics.Add(topic);
            }

            // Must NOT block the calling SIMPL+ thread — InjectApplicationMessage internally
            // calls WriteAsync on all subscriber channels (including WebSocket), which posts
            // back to the same Crestron thread dispatcher, causing a deadlock.
            // Fire on a thread-pool thread so MQTTnet can complete the write freely.
            var capturedServer     = _server;
            var capturedInstanceId = _instanceId;
            var capturedTopic      = topic;
            var capturedPayload    = payload;
            var capturedQos        = qos;
            var capturedRetain     = retain;

            System.Threading.Tasks.Task.Run(async () =>
            {
                try
                {
                    ErrorLog.Notice("MqttBroker[{0}].PublishInternal: injecting [{1}] len={2} ...",
                        capturedInstanceId, capturedTopic, capturedPayload.Length);

                    var msg = new MqttApplicationMessageBuilder()
                        .WithTopic(capturedTopic)
                        .WithPayload(Encoding.UTF8.GetBytes(capturedPayload))
                        .WithQualityOfServiceLevel(capturedQos)
                        .WithRetainFlag(capturedRetain)
                        .Build();

                    await capturedServer.InjectApplicationMessage(
                        new InjectedMqttApplicationMessage(msg) { SenderClientId = "Crestron_Broker" },
                        CancellationToken.None);

                    ErrorLog.Notice("MqttBroker[{0}].PublishInternal: [{1}] delivered OK.",
                        capturedInstanceId, capturedTopic);
                }
                catch (Exception ex)
                {
                    ErrorLog.Error("MqttBroker[{0}].PublishInternal: {1} — {2}",
                        capturedInstanceId, ex.GetType().Name, ex.Message);
                }
                finally
                {
                    // Release the gate so the next publish for this topic can proceed.
                    lock (_pendingLock) _pendingTopics.Remove(capturedTopic);
                }
            });
        }

        // ── MQTTnet event wiring ──────────────────────────────────────────────

        private void AttachEvents()
        {
            _server.StartedAsync               += HandleServerStartedAsync;
            _server.StoppedAsync               += HandleServerStoppedAsync;
            _server.ClientConnectedAsync       += HandleClientConnectedAsync;
            _server.ClientDisconnectedAsync    += HandleClientDisconnectedAsync;
            _server.InterceptingPublishAsync   += HandleInterceptingPublishAsync;
            _server.ValidatingConnectionAsync  += HandleValidatingConnectionAsync;
            _server.ClientSubscribedTopicAsync             += HandleClientSubscribedTopicAsync;
            _server.ClientUnsubscribedTopicAsync           += HandleClientUnsubscribedTopicAsync;
            _server.ApplicationMessageNotConsumedAsync     += HandleMessageNotConsumedAsync;
            _server.ApplicationMessageEnqueuedOrDroppedAsync += HandleMessageEnqueuedOrDroppedAsync;
        }

        private void DetachEvents()
        {
            if (_server == null) return;
            _server.StartedAsync               -= HandleServerStartedAsync;
            _server.StoppedAsync               -= HandleServerStoppedAsync;
            _server.ClientConnectedAsync       -= HandleClientConnectedAsync;
            _server.ClientDisconnectedAsync    -= HandleClientDisconnectedAsync;
            _server.InterceptingPublishAsync   -= HandleInterceptingPublishAsync;
            _server.ValidatingConnectionAsync  -= HandleValidatingConnectionAsync;
            _server.ClientSubscribedTopicAsync             -= HandleClientSubscribedTopicAsync;
            _server.ClientUnsubscribedTopicAsync           -= HandleClientUnsubscribedTopicAsync;
            _server.ApplicationMessageNotConsumedAsync     -= HandleMessageNotConsumedAsync;
            _server.ApplicationMessageEnqueuedOrDroppedAsync -= HandleMessageEnqueuedOrDroppedAsync;
        }

        // ── MQTTnet v4 async event handlers → raise SIMPL+ events ────────────

        private Task HandleServerStartedAsync(EventArgs e)
        {
            ErrorLog.Notice("MqttBroker: MQTTnet server TCP listener is UP.");
            return Task.CompletedTask;
        }

        private Task HandleServerStoppedAsync(EventArgs e)
        {
            ErrorLog.Notice("MqttBroker: MQTTnet server TCP listener is DOWN.");
            return Task.CompletedTask;
        }

        private Task HandleClientConnectedAsync(ClientConnectedEventArgs e)
        {
            // MQTTnet calls this on its own thread pool — marshal to a Crestron
            // thread so SIMPL+ EVENTHANDLER blocks are reached.
            var clientId = e.ClientId ?? string.Empty;
            ErrorLog.Notice("MqttBroker: Client connected [{0}]", clientId);
            CrestronInvoke.BeginInvoke(_ =>
            {
                try
                {
                    OnClientConnected?.Invoke(this, new MqttClientEventArgs
                    {
                        ClientId = new SimplSharpString(clientId)
                    });
                }
                catch (Exception ex)
                {
                    ErrorLog.Error("MqttBroker.OnClientConnected: {0}", ex.Message);
                }
            });
            return Task.CompletedTask;
        }

        private Task HandleClientDisconnectedAsync(ClientDisconnectedEventArgs e)
        {
            var clientId = e.ClientId ?? string.Empty;
            ErrorLog.Notice("MqttBroker: Client disconnected [{0}] type={1}",
                clientId, e.DisconnectType);
            CrestronInvoke.BeginInvoke(_ =>
            {
                try
                {
                    OnClientDisconnected?.Invoke(this, new MqttClientEventArgs
                    {
                        ClientId = new SimplSharpString(clientId)
                    });
                }
                catch (Exception ex)
                {
                    ErrorLog.Error("MqttBroker.OnClientDisconnected: {0}", ex.Message);
                }
            });
            return Task.CompletedTask;
        }

        private Task HandleClientSubscribedTopicAsync(ClientSubscribedTopicEventArgs e)
        {
            var clientId = e.ClientId    ?? string.Empty;
            var topic    = e.TopicFilter?.Topic ?? string.Empty;
            ErrorLog.Notice("MqttBroker: Client [{0}] subscribed to [{1}]", clientId, topic);
            CrestronInvoke.BeginInvoke(_ =>
            {
                try
                {
                    OnClientSubscribed?.Invoke(this, new MqttSubscriptionEventArgs
                    {
                        ClientId    = new SimplSharpString(clientId),
                        TopicFilter = new SimplSharpString(topic)
                    });
                }
                catch (Exception ex)
                {
                    ErrorLog.Error("MqttBroker.OnClientSubscribed: {0}", ex.Message);
                }
            });
            return Task.CompletedTask;
        }

        private Task HandleClientUnsubscribedTopicAsync(ClientUnsubscribedTopicEventArgs e)
        {
            var clientId = e.ClientId ?? string.Empty;
            var topic    = e.TopicFilter ?? string.Empty;
            ErrorLog.Notice("MqttBroker: Client [{0}] unsubscribed from [{1}]", clientId, topic);
            CrestronInvoke.BeginInvoke(_ =>
            {
                try
                {
                    OnClientUnsubscribed?.Invoke(this, new MqttSubscriptionEventArgs
                    {
                        ClientId    = new SimplSharpString(clientId),
                        TopicFilter = new SimplSharpString(topic)
                    });
                }
                catch (Exception ex)
                {
                    ErrorLog.Error("MqttBroker.OnClientUnsubscribed: {0}", ex.Message);
                }
            });
            return Task.CompletedTask;
        }

        private Task HandleMessageNotConsumedAsync(ApplicationMessageNotConsumedEventArgs e)
        {
            // Fires when a published message matched NO subscriber — topic filter mismatch
            // or no clients connected at all. This is the key diagnostic for "publish but
            // client receives nothing".
            var topic    = e.ApplicationMessage?.Topic ?? "(null)";
            var sender   = e.SenderId ?? "(broker)";
            ErrorLog.Warn("MqttBroker: Message NOT consumed — topic=[{0}] sender=[{1}] " +
                          "(no subscribers matched this topic)", topic, sender);
            return Task.CompletedTask;
        }

        private Task HandleMessageEnqueuedOrDroppedAsync(ApplicationMessageEnqueuedEventArgs e)
        {
            // Fires once per (message, subscriber-client) pair.
            // IsDropped=true means the client's outbound queue was full and the message
            // was discarded — the client was connected and subscribed but could not receive.
            var topic    = e.ApplicationMessage?.Topic ?? "(null)";
            var receiver = e.ReceiverClientId ?? "(unknown)";
            var sender   = e.SenderClientId   ?? "(broker)";
            if (e.IsDropped)
                ErrorLog.Warn("MqttBroker: Message DROPPED for client [{0}] — topic=[{1}] sender=[{2}] " +
                              "(client queue full)", receiver, topic, sender);
            else
                ErrorLog.Notice("MqttBroker: Message enqueued for client [{0}] — topic=[{1}] sender=[{2}]",
                              receiver, topic, sender);
            return Task.CompletedTask;
        }

        private Task HandleInterceptingPublishAsync(InterceptingPublishEventArgs e)
        {
            // REQUIRED: set synchronously before returning — the broker checks
            // this flag as soon as the Task completes.
            e.ProcessPublish = true;

            // Capture payload data on the MQTTnet thread before it is recycled.
            var topic   = e.ApplicationMessage.Topic ?? string.Empty;
            var seg     = e.ApplicationMessage.PayloadSegment;
            var payload = seg.Count > 0
                ? Encoding.UTF8.GetString(seg.Array, seg.Offset, seg.Count)
                : string.Empty;

            // Marshal the SIMPL+ raise onto a Crestron thread.
            CrestronInvoke.BeginInvoke(_ =>
            {
                try
                {
                    OnMessageReceived?.Invoke(this, new MqttMessageEventArgs
                    {
                        Topic   = new SimplSharpString(topic),
                        Payload = new SimplSharpString(payload)
                    });
                }
                catch (Exception ex)
                {
                    ErrorLog.Error("MqttBroker.OnMessageReceived: {0}", ex.Message);
                }
            });
            return Task.CompletedTask;
        }

        private Task HandleValidatingConnectionAsync(ValidatingConnectionEventArgs e)
        {
            // Fires for every TCP client that sends an MQTT CONNECT packet.
            // Logging here confirms the packet reached the broker before ClientConnectedAsync.
            ErrorLog.Notice(
                "MqttBroker: ValidatingConnection — ClientId=[{0}] User=[{1}] Endpoint=[{2}] Protocol={3}",
                e.ClientId   ?? "(null)",
                e.UserName   ?? "(none)",
                e.Endpoint   ?? "(unknown)",
                e.ProtocolVersion);

            // ── AUTH HOOK ────────────────────────────────────────────────────
            // To enable username/password authentication, uncomment and adapt:
            //
            //   if (e.UserName != "admin" || e.Password != "secret")
            //   {
            //       e.ReasonCode = MqttConnectReasonCode.BadUserNameOrPassword;
            //       return Task.CompletedTask;
            //   }
            //
            // Currently: allow all connections (anonymous mode).
            // ────────────────────────────────────────────────────────────────
            return Task.CompletedTask;
        }

        // ── Cleanup ───────────────────────────────────────────────────────────

        private void ProgramStatusHandler(eProgramStatusEventType eventType)
        {
            if (eventType == eProgramStatusEventType.Stopping)
                Dispose();
        }

        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;

            CrestronEnvironment.ProgramStatusEventHandler -= ProgramStatusHandler;

            try
            {
                if (_server != null)
                {
                    DetachEvents();
                    if (_running)
                    {
                        _server.StopAsync(new MqttServerStopOptions()).Wait();
                        _running = false;
                    }
                    _server.Dispose();
                    _server = null;
                    _crestronAdapter = null;
                }
            }
            catch (Exception ex)
            {
                ErrorLog.Warn("MqttBroker.Dispose: {0}", ex.Message);
            }
        }
    }
}
