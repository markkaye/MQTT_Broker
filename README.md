# Crestron MQTT Broker Module

A Crestron 4-Series S# library that runs an embedded MQTT broker directly on a Crestron processor. Built on [MQTTnet 4.3.7](https://github.com/dotnet/MQTTnet).

Developed to host AVStudio reference files on Crestron processor

## Features

- Embedded MQTT broker — no external broker required
- Start/stop broker on any TCP port
- Publish messages from the processor to connected clients
- Full QoS support (0, 1, 2) and retained messages via `PublishEx`
- SIMPL+ events for client connect/disconnect, message received, and subscribe/unsubscribe

## SIMPL+ Events

| Event | Description |
|---|---|
| `OnBrokerStarted` | Broker is listening |
| `OnBrokerStopped` | Broker has stopped |
| `OnClientConnected` | A client connected (ClientId) |
| `OnClientDisconnected` | A client disconnected (ClientId) |
| `OnMessageReceived` | Message received (Topic, Payload) |
| `OnClientSubscribed` | Client subscribed to a topic filter |
| `OnClientUnsubscribed` | Client unsubscribed from a topic filter |

## Usage

```
// Start broker on port 1883
myBroker.StartBroker(1883);

// Publish a message (QoS 0, not retained)
myBroker.Publish("home/status", "online");

// Publish with QoS and retain flag
myBroker.PublishEx("home/status", "online", 1, 1);

// Stop broker
myBroker.StopBroker();
```

## Dependencies

- Crestron SimplSharp SDK 2.21.184
- MQTTnet 4.3.7.1207
- Target: .NET 4.7.2

## Contents

- `MQTT_Broker/` — S# library source
- `SIMPL+/MQTT Demo_archive.zip` — SIMPL+ demo program
- `SIMPL+/mqtt test.html` — Browser-based MQTT test client
