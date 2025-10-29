// Cap'n Web Server Example with ReadableStream
import http from "node:http";
import { WebSocketServer } from 'ws';
import { RpcTarget, newWebSocketRpcSession, nodeHttpBatchRpcResponse } from "capnweb";

// Server API that provides streaming data
class StreamingAPI extends RpcTarget {
  // Example 1: Stream a sequence of numbers
  getNumberStream(count) {
    let index = 0;
    return new ReadableStream({
      pull(controller) {
        if (index < count) {
          controller.enqueue(index++);
          console.log(`[Server] Sent number: ${index - 1}`);
        } else {
          controller.close();
          console.log(`[Server] Stream closed`);
        }
      }
    });
  }

  // Example 2: Stream large text data in chunks
  getLargeTextStream() {
    const chunks = [
      "This is the first chunk of data.\n",
      "Here's the second chunk with more content.\n",
      "Third chunk continues the stream.\n",
      "Fourth and final chunk completes the data.\n"
    ];
    let index = 0;

    return new ReadableStream({
      pull(controller) {
        if (index < chunks.length) {
          controller.enqueue(chunks[index]);
          console.log(`[Server] Sent chunk ${index + 1}/${chunks.length}`);
          index++;
        } else {
          controller.close();
          console.log(`[Server] Text stream completed`);
        }
      }
    });
  }

  // Example 3: Simulated real-time data stream with delays
  getRealtimeDataStream(intervalMs = 500, totalItems = 5) {
    let count = 0;
    let intervalId;

    return new ReadableStream({
      start(controller) {
        console.log(`[Server] Starting real-time stream`);
        intervalId = setInterval(() => {
          if (count < totalItems) {
            const data = {
              timestamp: new Date().toISOString(),
              value: Math.random() * 100,
              count: count++
            };
            controller.enqueue(data);
            console.log(`[Server] Streamed real-time data:`, data);
          } else {
            clearInterval(intervalId);
            controller.close();
            console.log(`[Server] Real-time stream completed`);
          }
        }, intervalMs);
      },
      cancel() {
        if (intervalId) {
          clearInterval(intervalId);
          console.log(`[Server] Stream cancelled by client`);
        }
      }
    });
  }

  // Example 4: Stream binary data (Uint8Array)
  getBinaryStream() {
    const data = [
      new Uint8Array([1, 2, 3, 4, 5]),
      new Uint8Array([6, 7, 8, 9, 10]),
      new Uint8Array([11, 12, 13, 14, 15])
    ];
    let index = 0;

    return new ReadableStream({
      pull(controller) {
        if (index < data.length) {
          controller.enqueue(data[index]);
          console.log(`[Server] Sent binary chunk:`, Array.from(data[index]));
          index++;
        } else {
          controller.close();
        }
      }
    });
  }
}

// Create HTTP server
const httpServer = http.createServer(async (request, response) => {
  if (request.headers.upgrade?.toLowerCase() === 'websocket') {
    // WebSocket upgrade - handled by WebSocketServer
    return;
  }

  if (request.url === "/api") {
    try {
      await nodeHttpBatchRpcResponse(request, response, new StreamingAPI(), {
        headers: { "Access-Control-Allow-Origin": "*" }
      });
    } catch (err) {
      response.writeHead(500, { 'content-type': 'text/plain' });
      response.end(String(err?.stack || err));
    }
    return;
  }

  response.writeHead(404, { 'content-type': 'text/plain' });
  response.end("Not Found\n\nAvailable endpoints:\n- WebSocket: ws://localhost:8080\n- HTTP Batch: POST http://localhost:8080/api");
});

// Add WebSocket support
const wsServer = new WebSocketServer({ server: httpServer });
wsServer.on('connection', (ws) => {
  console.log('[Server] WebSocket client connected');
  newWebSocketRpcSession(ws, new StreamingAPI());
});

// Start server
const PORT = 8080;
httpServer.listen(PORT, () => {
  console.log(`\n🚀 Cap'n Web Server with Streaming started!`);
  console.log(`   WebSocket: ws://localhost:${PORT}`);
  console.log(`   HTTP Batch: http://localhost:${PORT}/api`);
  console.log(`\n   Run client.js to test streaming examples\n`);
});
