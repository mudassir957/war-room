import ws from 'k6/ws';
import { check } from 'k6';

export const options = {
  stages: [
    { duration: '30s', target: 500 },
    { duration: '1m', target: 500 },
    { duration: '10s', target: 0 },
  ],
};

export default function () {
  const url = `ws://localhost:8080/rooms/load/ws?user=vu${__VU}`;
  const res = ws.connect(url, {}, (socket) => {
    socket.setTimeout(() => socket.close(), 60000);
  });
  check(res, { connected: (r) => r && r.status === 101 });
}