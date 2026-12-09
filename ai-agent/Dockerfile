FROM python:3.12-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /opt/mq-agent
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY agent.py prompt_inventory.json ./
USER 1000:1000
ENTRYPOINT ["python", "agent.py", "--reports-dir", "/reports"]
