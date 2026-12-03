# Web demo: build ra file tĩnh rồi phục vụ bằng nginx cho gọn trong Docker.
# Context là thư mục gốc Search-demo nên đường dẫn COPY tính từ gốc.
FROM node:20 AS build
WORKDIR /web
COPY web/package.json ./
RUN npm install
COPY web/. ./
RUN npm run build

FROM nginx:alpine
# Config proxy /api -> các service backend (vite proxy chỉ có tác dụng lúc dev).
COPY web/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /web/dist /usr/share/nginx/html
EXPOSE 80
