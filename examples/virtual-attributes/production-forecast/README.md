# production-forecast

SQLite stores four fixture rows. At 08:10 UTC only 40 kW is current. The range through 08:59:59.999 includes future planned power, a true stop with zero power and a missing estimate. For Explore select `plannedPower` beside measured power on the same UTC axis. The first 30-minute average is 41.25 kW. Numeric sampling of `isStoppage` fails. Raw Table reads preserve booleans.

Grant the reader `read:uns` and the path `example/plant/line-1/furnace/schedule/main/forecast`. Enable the declared binding in the reviewed instance configuration. No Catalog grant, source read or MQTT observation publish permission is needed. A managed proxy uses the launch-specific route registration and accepts only a Controller-signed read. Permit discovery metadata on its launch-specific UNS infrastructure branch. Only a read invokes the data function.

Copy this directory into an empty project with Node 22.13+ and run `npm install`, then `npm test` or `npm start`. The example runs assertions on synthetic data and exits. No real credentials or remote connections are needed. The exported `register` function is for a managed API proxy. Use reviewed configuration and Controller-issued credentials when deploying.
