import { FastifyInstance } from 'fastify';
import { RedisStore } from '../store/RedisStore.js';

export function registerWebSocket(app: FastifyInstance, store: RedisStore) {
  const clients = new Set<import('ws').WebSocket>();

  // WebSocket endpoint for real-time events
  app.get('/ws', { websocket: true }, (socket) => {
    clients.add(socket);
    console.log(`[WebSocket] Client connected (total: ${clients.size})`);

    socket.on('close', () => {
      clients.delete(socket);
      console.log(`[WebSocket] Client disconnected (total: ${clients.size})`);
    });

    socket.on('error', () => {
      clients.delete(socket);
    });
  });

  // Subscribe to Redis events and broadcast to WebSocket clients
  store.onMessage(store.key('events'), (message) => {
    for (const client of clients) {
      if (client.readyState === 1 /* WebSocket.OPEN */) {
        client.send(message);
      }
    }
  });

  return { clients };
}
