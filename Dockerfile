FROM python:3.12-slim
WORKDIR /app
COPY server.py skill.md ./
EXPOSE 10000
ENV PORT=10000
CMD ["python3", "server.py"]
