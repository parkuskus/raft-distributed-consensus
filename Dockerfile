FROM node:22-bookworm-slim

WORKDIR /app
RUN apt-get update \
  && apt-get install -y --no-install-recommends iproute2 iputils-ping \
  && rm -rf /var/lib/apt/lists/*

COPY package.json package-lock.json ./
COPY client/package.json ./client/package.json
COPY shared/package.json ./shared/package.json
COPY server/package.json ./server/package.json
RUN npm ci

COPY . .
RUN chmod 755 scripts/tc-add.sh scripts/tc-del.sh

CMD ["npm", "run", "server"]
