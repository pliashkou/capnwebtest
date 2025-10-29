// Cap'n Web Client Example - Consuming ReadableStreams
import { newWebSocketRpcSession } from "capnweb";

// Connect to server via WebSocket
console.log('🔌 Connecting to server...\n');
using api = newWebSocketRpcSession("ws://localhost:8080");

// Helper function to read all chunks from a stream
async function consumeStream(stream, name) {
  console.log(`📥 [${name}] Starting to read stream...`);
  const reader = stream.getReader();
  const chunks = [];

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        console.log(`✅ [${name}] Stream completed. Received ${chunks.length} chunks.\n`);
        break;
      }
      chunks.push(value);
      console.log(`   [${name}] Received:`, value);
    }
  } finally {
    reader.releaseLock();
  }

  return chunks;
}

// Run examples
async function runExamples() {
  try {
    // Example 1: Stream numbers
    console.log('═══════════════════════════════════════');
    console.log('Example 1: Number Stream');
    console.log('═══════════════════════════════════════');
    const numberStream = await api.getNumberStream(5);
    const numbers = await consumeStream(numberStream, 'Numbers');
    console.log('Result:', numbers);
    console.log();

    // Example 2: Stream text chunks
    console.log('═══════════════════════════════════════');
    console.log('Example 2: Text Chunk Stream');
    console.log('═══════════════════════════════════════');
    const textStream = await api.getLargeTextStream();
    const textChunks = await consumeStream(textStream, 'Text');
    console.log('Combined text:\n' + textChunks.join(''));
    console.log();

    // Example 3: Real-time data stream
    console.log('═══════════════════════════════════════');
    console.log('Example 3: Real-time Data Stream (500ms intervals)');
    console.log('═══════════════════════════════════════');
    const realtimeStream = await api.getRealtimeDataStream(500, 5);
    const realtimeData = await consumeStream(realtimeStream, 'Real-time');
    console.log('Real-time data points:', realtimeData);
    console.log();

    // Example 4: Binary data stream
    console.log('═══════════════════════════════════════');
    console.log('Example 4: Binary Data Stream');
    console.log('═══════════════════════════════════════');
    const binaryStream = await api.getBinaryStream();
    const reader = binaryStream.getReader();

    console.log('📥 [Binary] Reading binary chunks...');
    let binaryChunks = [];
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      binaryChunks.push(value);
      console.log(`   [Binary] Received Uint8Array:`, Array.from(value));
    }
    reader.releaseLock();
    console.log(`✅ [Binary] Stream completed. Received ${binaryChunks.length} binary chunks.\n`);

    // Example 5: Process stream with async iteration (manual)
    console.log('═══════════════════════════════════════');
    console.log('Example 5: Processing Stream Manually');
    console.log('═══════════════════════════════════════');
    const stream5 = await api.getNumberStream(3);
    const reader5 = stream5.getReader();

    console.log('📥 [Manual] Processing each chunk as it arrives...');
    let sum = 0;
    while (true) {
      const { done, value } = await reader5.read();
      if (done) break;
      sum += value;
      console.log(`   [Manual] Received ${value}, running sum: ${sum}`);
    }
    reader5.releaseLock();
    console.log(`✅ [Manual] Final sum: ${sum}\n`);

    // Example 6: Pipe stream to another destination (demo)
    console.log('═══════════════════════════════════════');
    console.log('Example 6: Stream Processing with Transform');
    console.log('═══════════════════════════════════════');
    const stream6 = await api.getNumberStream(4);

    // Create a transform stream to double the numbers
    const transformStream = new TransformStream({
      transform(chunk, controller) {
        console.log(`   [Transform] Doubling ${chunk} → ${chunk * 2}`);
        controller.enqueue(chunk * 2);
      }
    });

    // Pipe through transform
    const transformedStream = stream6.pipeThrough(transformStream);
    const doubled = await consumeStream(transformedStream, 'Transformed');
    console.log('Doubled numbers:', doubled);
    console.log();

    console.log('═══════════════════════════════════════');
    console.log('✨ All examples completed successfully!');
    console.log('═══════════════════════════════════════');

  } catch (error) {
    console.error('❌ Error:', error);
  }
}

// Run all examples
runExamples();
