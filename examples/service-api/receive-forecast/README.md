# receive-forecast

POST `/api/example/plant/line-1/furnace/schedule/main/receive` with `{"time":"2026-12-15T08:15:00.000Z","power":42.5}`. Grant that service path without the `/api/` prefix. A valid row returns HTTP 202 and `{"accepted":true}`. Invalid input returns 400. A caller without the path gets 403. The offline test models the JWT path check with the SDK matcher. The managed server verifies JWTs before the handler. This service-only route does not create an attribute or an offer.

Copy this directory into an empty project with Node 22.13+ and run `npm install`, then `npm test` or `npm start`. The example runs assertions on synthetic data and exits. No real credentials or remote connections are needed. The exported `register` function is for a managed API proxy. Use reviewed configuration and Controller-issued credentials when deploying.
