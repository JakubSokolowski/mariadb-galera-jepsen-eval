FROM oven/bun:1-debian
WORKDIR /app
COPY package.json ./
RUN bun install
COPY jakubsokolowski-savescum-0.1.0.tgz /tmp/savescum-sdk.tgz
RUN mkdir -p /app/node_modules/@jakubsokolowski/savescum \
    && tar -xzf /tmp/savescum-sdk.tgz --strip-components=1 -C /app/node_modules/@jakubsokolowski/savescum \
    && rm -f /tmp/savescum-sdk.tgz
COPY elle.ts driver.ts ./
CMD ["bun", "run", "driver.ts"]
