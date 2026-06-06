// MqttClientModule.cs
// MQTT client S# class for Crestron 4-Series.
// File reading is handled in SIMPL+ using native FileOpen/FileRead calls
// (same pattern as WebSocketServer4Series).  This class only handles the
// MQTT transport: connect, disconnect, publish a string, subscribe/unsubscribe.
//
// SIMPL+ API
// ──────────
// Methods:
//   Connect(host, port, clientId, username, password)
//   Disconnect()
//   PublishString(topic, payload, qos, retain)
//   Subscribe(topic, qos)
//   Unsubscribe(topic)
//
// Events (RegisterEvent in SIMPL+):
//   OnConnected       (MqttClientModule sender, EventArgs args)
//   OnDisconnected    (MqttClientModule sender, EventArgs args)
//   OnMessageReceived (MqttClientModule sender, MqttMessageEventArgs args)
//   OnError           (MqttClientModule sender, MqttErrorEventArgs args)

using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Crestron.SimplSharp;
using MQTTnet;
using MQTTnet.Client;
using MQTTnet.Protocol;

namespace MqttBridgeModule
{
    // ── Error event args ─────────────────────────────────────────────────────

    public class MqttErrorEventArgs : EventArgs
    {
        public SimplSharpString Message { get; set; }
    }

    // ── MQTT Client wrapper ───────────────────────────────────────────────────

    public class MqttClientModule : IDisposable
    {
        private IMqttClient          _client;
        private readonly MqttFactory _factory = new MqttFactory();
        private bool                 _disposed;

        // ── Events ────────────────────────────────────────────────────────────

        public event EventHandler<EventArgs>            OnConnected;
        public event EventHandler<EventArgs>            OnDisconnected;
        public event EventHandler<MqttMessageEventArgs> OnMessageReceived;
        public event EventHandler<MqttErrorEventArgs>   OnError;

        // ── Public API ────────────────────────────────────────────────────────

        /// <summary>
        /// Connect to an MQTT broker.
        /// Pass "//" for clientId, username, or password to indicate "not specified".
        /// clientId="//" generates an automatic ID; username="//" means anonymous access.
        /// </summary>
        public void Connect(SimplSharpString host, ushort port,
                            SimplSharpString clientId,
                            SimplSharpString username,
                            SimplSharpString password)
        {
            CrestronInvoke.BeginInvoke(_ =>
                ConnectInternal(host.ToString(), port,
                                clientId.ToString(),
                                username.ToString(),
                                password.ToString()));
        }

        public void Disconnect()
        {
            CrestronInvoke.BeginInvoke(_ => DisconnectInternal());
        }

        /// <summary>
        /// Publish a string payload (e.g. JSON already loaded in SIMPL+).
        /// qos: 0=AtMostOnce, 1=AtLeastOnce, 2=ExactlyOnce.
        /// retain: 0=off, 1=on.
        /// </summary>
        public void PublishString(SimplSharpString topic, SimplSharpString payload,
                                  ushort qos, ushort retain)
        {
            CrestronInvoke.BeginInvoke(_ =>
                PublishInternal(topic.ToString(), payload.ToString(),
                                (MqttQualityOfServiceLevel)(qos > 2 ? 2 : qos),
                                retain != 0));
        }

        /// <summary>Subscribe to a topic filter.</summary>
        public void Subscribe(SimplSharpString topic, ushort qos)
        {
            CrestronInvoke.BeginInvoke(_ => SubscribeInternal(topic.ToString(), qos));
        }

        /// <summary>Unsubscribe from a topic filter.</summary>
        public void Unsubscribe(SimplSharpString topic)
        {
            CrestronInvoke.BeginInvoke(_ => UnsubscribeInternal(topic.ToString()));
        }

        // ── Internal implementations ──────────────────────────────────────────

        // "//" is the SIMPL+ sentinel meaning "not specified" — treat it the same as empty.
        private static bool IsBlank(string s) =>
            string.IsNullOrEmpty(s) || s == "//";

        private void ConnectInternal(string host, ushort port, string clientId,
                                     string username, string password)
        {
            try
            {
                if (_client != null)
                {
                    try { if (_client.IsConnected) _client.DisconnectAsync().Wait(); }
                    catch { }
                    _client.Dispose();
                    _client = null;
                }

                _client = _factory.CreateMqttClient();
                _client.ConnectedAsync                  += HandleConnected;
                _client.DisconnectedAsync               += HandleDisconnected;
                _client.ApplicationMessageReceivedAsync += HandleMessageReceived;

                var optBuilder = new MqttClientOptionsBuilder()
                    .WithTcpServer(host, port)
                    .WithClientId(IsBlank(clientId)
                        ? "CrestronMqttClient_" + Environment.MachineName
                        : clientId)
                    .WithCleanSession(true)
                    .WithKeepAlivePeriod(TimeSpan.FromSeconds(30));

                if (!IsBlank(username))
                    optBuilder = optBuilder.WithCredentials(username,
                        IsBlank(password) ? string.Empty : password);

                ErrorLog.Notice("MqttClientModule: Connecting to {0}:{1} as '{2}' ...",
                    host, port, clientId);

                _client.ConnectAsync(optBuilder.Build(), CancellationToken.None).Wait();
            }
            catch (AggregateException aex)
            {
                var inner = aex.InnerException ?? aex;
                ErrorLog.Error("MqttClientModule.Connect: {0}", inner.Message);
                FireError(inner.Message);
            }
            catch (Exception ex)
            {
                ErrorLog.Error("MqttClientModule.Connect: {0}", ex.Message);
                FireError(ex.Message);
            }
        }

        private void DisconnectInternal()
        {
            try
            {
                if (_client != null && _client.IsConnected)
                {
                    ErrorLog.Notice("MqttClientModule: Disconnecting ...");
                    _client.DisconnectAsync().Wait();
                }
            }
            catch (Exception ex)
            {
                ErrorLog.Warn("MqttClientModule.Disconnect: {0}", ex.Message);
            }
        }

        private void PublishInternal(string topic, string payload,
                                     MqttQualityOfServiceLevel qos, bool retain)
        {
            try
            {
                if (_client == null || !_client.IsConnected)
                {
                    ErrorLog.Warn("MqttClientModule.Publish: not connected — dropping '{0}'.", topic);
                    FireError("Not connected");
                    return;
                }

                var message = new MqttApplicationMessageBuilder()
                    .WithTopic(topic)
                    .WithPayload(Encoding.UTF8.GetBytes(payload))
                    .WithQualityOfServiceLevel(qos)
                    .WithRetainFlag(retain)
                    .Build();

                ErrorLog.Notice("MqttClientModule.Publish: topic='{0}' qos={1} retain={2} len={3}",
                    topic, (int)qos, retain, payload.Length);

                _client.PublishAsync(message, CancellationToken.None).Wait();
            }
            catch (AggregateException aex)
            {
                var inner = aex.InnerException ?? aex;
                ErrorLog.Error("MqttClientModule.Publish: {0}", inner.Message);
                FireError(inner.Message);
            }
            catch (Exception ex)
            {
                ErrorLog.Error("MqttClientModule.Publish: {0}", ex.Message);
                FireError(ex.Message);
            }
        }

        private void SubscribeInternal(string topic, ushort qos)
        {
            try
            {
                if (_client == null || !_client.IsConnected)
                {
                    ErrorLog.Warn("MqttClientModule.Subscribe: not connected.");
                    return;
                }
                var level = (MqttQualityOfServiceLevel)(qos > 2 ? 2 : qos);
                var opts  = _factory.CreateSubscribeOptionsBuilder()
                    .WithTopicFilter(f => f.WithTopic(topic).WithQualityOfServiceLevel(level))
                    .Build();
                ErrorLog.Notice("MqttClientModule.Subscribe: topic='{0}' qos={1}", topic, qos);
                _client.SubscribeAsync(opts, CancellationToken.None).Wait();
            }
            catch (Exception ex)
            {
                ErrorLog.Error("MqttClientModule.Subscribe: {0}", ex.Message);
                FireError(ex.Message);
            }
        }

        private void UnsubscribeInternal(string topic)
        {
            try
            {
                if (_client == null || !_client.IsConnected) return;
                var opts = _factory.CreateUnsubscribeOptionsBuilder()
                    .WithTopicFilter(topic).Build();
                ErrorLog.Notice("MqttClientModule.Unsubscribe: topic='{0}'", topic);
                _client.UnsubscribeAsync(opts, CancellationToken.None).Wait();
            }
            catch (Exception ex)
            {
                ErrorLog.Error("MqttClientModule.Unsubscribe: {0}", ex.Message);
            }
        }

        // ── MQTTnet callbacks ─────────────────────────────────────────────────

        private Task HandleConnected(MqttClientConnectedEventArgs e)
        {
            ErrorLog.Notice("MqttClientModule: Connected.");
            CrestronInvoke.BeginInvoke(_ =>
            {
                try { OnConnected?.Invoke(this, EventArgs.Empty); }
                catch (Exception ex) { ErrorLog.Error("MqttClientModule.OnConnected: {0}", ex.Message); }
            });
            return Task.CompletedTask;
        }

        private Task HandleDisconnected(MqttClientDisconnectedEventArgs e)
        {
            ErrorLog.Notice("MqttClientModule: Disconnected (reason={0}).",
                e.ReasonString ?? e.Reason.ToString());
            CrestronInvoke.BeginInvoke(_ =>
            {
                try { OnDisconnected?.Invoke(this, EventArgs.Empty); }
                catch (Exception ex) { ErrorLog.Error("MqttClientModule.OnDisconnected: {0}", ex.Message); }
            });
            return Task.CompletedTask;
        }

        private Task HandleMessageReceived(MqttApplicationMessageReceivedEventArgs e)
        {
            var topic   = e.ApplicationMessage.Topic ?? string.Empty;
            var seg     = e.ApplicationMessage.PayloadSegment;
            var payload = seg.Count > 0
                ? Encoding.UTF8.GetString(seg.Array, seg.Offset, seg.Count)
                : string.Empty;

            ErrorLog.Notice("MqttClientModule: Rx topic='{0}' len={1}", topic, payload.Length);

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
                    ErrorLog.Error("MqttClientModule.OnMessageReceived: {0}", ex.Message);
                }
            });
            return Task.CompletedTask;
        }

        // ── Helpers ───────────────────────────────────────────────────────────

        private void FireError(string message)
        {
            CrestronInvoke.BeginInvoke(_ =>
            {
                try
                {
                    OnError?.Invoke(this, new MqttErrorEventArgs
                    {
                        Message = new SimplSharpString(message)
                    });
                }
                catch { }
            });
        }

        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            try
            {
                if (_client != null)
                {
                    if (_client.IsConnected) _client.DisconnectAsync().Wait();
                    _client.Dispose();
                    _client = null;
                }
            }
            catch { }
        }
    }
}
