# syntax=docker/dockerfile:1
# Supplies the receipted TDL build and its corresponding source.
FROM ghcr.io/homomimo/telegram-forwarder-web@sha256:596d0b2fb7648d4827fef791742c262687950684a3571324d80b49ab8fe999d7
USER 0:0
# Keep the bundled TDL and discard the upstream web application.
RUN rm -rf /app && mkdir /app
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
COPY VERSION channel_input.py accounts.py admin_panel.py clone_receipts.py console_http.py file_staging.py forward_records.py gen_kurigram_session.py launch.py manual_forward.py monitor_clone.py queue_view.py relay_delivery.py review_placeholder.py task_journal.py tdl-forward.py telegram_client.py update_bridge.py versions.py vps_https.py web_sessions.py ./
RUN if [ "$APP_VERSION" != dev ]; then printf '%s\n' "$APP_VERSION" > VERSION; fi
COPY static/ ./static/
EXPOSE 8765
CMD ["python", "launch.py"]
