FROM nodered/node-red:4.0.9
USER root
RUN npm install --prefix /opt/streaming --omit=dev --no-audit --no-fund kafkajs@2.2.4
COPY --chown=node-red:node-red settings.js flows.json /opt/streaming/
COPY --chown=node-red:node-red consumidor.js /opt/streaming/
USER node-red
ENTRYPOINT ["node", "/usr/src/node-red/node_modules/node-red/red.js", "--userDir", "/data", "--settings", "/opt/streaming/settings.js", "/opt/streaming/flows.json"]
