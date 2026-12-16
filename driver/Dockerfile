FROM oven/bun:1-debian
WORKDIR /app
COPY package.json ./
RUN bun install
COPY savescum.ts elle.ts driver.ts ./
CMD ["bun", "run", "driver.ts"]
