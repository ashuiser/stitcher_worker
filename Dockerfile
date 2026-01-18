FROM node:24-alpine AS builder1

WORKDIR /tmp

RUN apk add --no-cache curl tar xz && \
    mkdir ffmpeglib && \
    cd ffmpeglib && \
    curl -L https://github.com/BtbN/FFmpeg-Builds/releases/download/latest/ffmpeg-master-latest-linux64-gpl.tar.xz -o ffmpeg.tar.xz && \
    tar -xJf ffmpeg.tar.xz && \
    mv ffmpeg-master-latest-linux64-gpl/bin/ffmpeg /tmp/ffmpeg

FROM node:24-alpine AS builder2

WORKDIR /app

COPY package*.json ./
RUN npm install

COPY tsconfig.json ./
COPY index.ts ./
RUN npm run build

FROM node:24-alpine AS runner

WORKDIR /app

COPY package*.json ./
RUN npm install --omit=dev

COPY --from=builder1 /tmp/ffmpeg /usr/local/bin/
COPY --from=builder2 /app/dist ./

CMD ["node", "index.js"]