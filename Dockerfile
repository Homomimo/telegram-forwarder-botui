# syntax=docker/dockerfile:1
# Reuse the pinned runtime and build the bundled TDL from this checkout.
ARG RELAY_RUNTIME=ghcr.io/homomimo/telegram-forwarder-web@sha256:596d0b2fb7648d4827fef791742c262687950684a3571324d80b49ab8fe999d7
FROM --platform=$BUILDPLATFORM ${RELAY_RUNTIME} AS tdl-source
USER 0:0
COPY tdl_patch/ /build/tdl_patch/
RUN python /build/tdl_patch/build.py /build/tdl-source

FROM --platform=$BUILDPLATFORM golang:1.25.8-bookworm@sha256:4557cf171e3cdf5053a298d5171b1a5f5734d920260c25f22c79e94760eb2084 AS tdl-build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY --from=tdl-source /build/tdl-source/ ./
ENV CGO_ENABLED=0
RUN go test ./cmd ./core/forwarder ./core/relaywatch ./core/tclient \
    && GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -buildvcs=false \
        -ldflags '-s -w -X github.com/iyear/tdl/pkg/consts.Version=0.20.4-relay4' -o /out/tdl .

FROM ${RELAY_RUNTIME}
USER 0:0
# Replace the bundled binary and its corresponding source. Drop the upstream web application.
RUN rm -rf /app /usr/share/doc/tdl/source /usr/share/doc/tdl/patch && mkdir /app
COPY --from=tdl-build /out/tdl /usr/local/bin/tdl
COPY --from=tdl-source /build/tdl-source/ /usr/share/doc/tdl/source/
COPY --from=tdl-source /build/tdl-source/LICENSE /usr/share/doc/tdl/LICENSE
COPY tdl_patch/ /usr/share/doc/tdl/patch/
WORKDIR /app
COPY requirements.txt ./
RUN python -m pip uninstall -y Telethon && python -m pip install --no-cache-dir -r requirements.txt
ENV RELAY_MODE=live RELAY_DATA=/data BIND=0.0.0.0 PORT=8765 TZ=Asia/Shanghai
ARG APP_VERSION=dev
ENV RELAY_VERSION=${APP_VERSION}
LABEL org.opencontainers.image.title="Telegram Forwarder · Bot + WebUI" \
      org.opencontainers.image.version="${APP_VERSION}" \
      io.github.homomimo.telegram-forwarder.data-layout="flat" \
      io.github.homomimo.telegram-forwarder.bot-update="1"
COPY VERSION channel_input.py accounts.py admin_panel.py clone_receipts.py console_http.py file_staging.py forward_records.py gen_kurigram_session.py launch.py manual_forward.py monitor_clone.py queue_view.py relay_delivery.py review_placeholder.py task_journal.py tdl-forward.py tdl_monitor.py telegram_client.py update_bridge.py versions.py vps_https.py web_sessions.py ./
RUN if [ "$APP_VERSION" != dev ]; then printf '%s\n' "$APP_VERSION" > VERSION; fi
COPY static/ ./static/
EXPOSE 8765
CMD ["python", "launch.py"]
