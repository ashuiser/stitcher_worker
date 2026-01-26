FROM node:24-bookworm AS build
WORKDIR /app

COPY package*.json ./
RUN npm ci

COPY tsconfig.json ./
COPY *.ts ./

RUN npm run build

FROM node:24-bookworm AS runner

RUN apt-get update && \
    apt-get install -y ffmpeg

WORKDIR /app

COPY --from=build /app/dist ./dist
COPY package*.json ./
RUN npm ci --omit=dev

CMD ["node", "dist/index.js"]
