# calculated-temperature

A query for 08:00–08:29:59.999 UTC on 2026-12-15 with a 30-minute Avg bucket returns 20.5 °C with Min 20 and Max 21. A window over one day or Sum is rejected. No time series is created on startup.

Grant the reader `read:uns` and the path `example/plant/line-1/furnace/zone/main/calculated-temperature`. Enable the declared binding in the reviewed instance configuration. No Catalog grant, source read or MQTT observation publish permission is needed. A managed proxy uses the launch-specific route registration and accepts only a Controller-signed read. Permit discovery metadata on its launch-specific UNS infrastructure branch. Only a read invokes the data function.

Copy this directory into an empty project with Node 22.13+ and run `npm install`, then `npm test` or `npm start`. The example runs assertions on synthetic data and exits. No real credentials or remote connections are needed. The exported `register` function is for a managed API proxy. Use reviewed configuration and Controller-issued credentials when deploying.
