# production-plan

Grant the caller the production-plan JSON route declared in `package.json`. An administrator must review the source, response and audience under Service access. Only the approved planned power path is read. GET takes `from` and `to` with timezone as in `config-example.json`. `node example.mjs > plan.json` exports `{"rows":[{"time":"2026-12-15T08:00:00.000Z","plannedPower":42.5}]}`. A denied caller receives 403 before history is requested. The offline example supplies a simulated broker to the real SDK client. The managed proxy uses the runtime token provider and its own launch binding.

Copy this directory into an empty project with Node 22.13+ and run `npm install`, then `npm test` or `npm start`. The example runs assertions on synthetic data and exits. No real credentials or remote connections are needed. The exported `register` function is for a managed API proxy. Use reviewed configuration and Controller-issued credentials when deploying.
