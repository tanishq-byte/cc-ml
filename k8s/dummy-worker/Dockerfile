FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY k8s/dummy-worker/requirements.txt /app/requirements.txt

# Install CPU-only PyTorch for Linux ARM64.
RUN pip install --no-cache-dir \
    --index-url https://download.pytorch.org/whl/cpu \
    --extra-index-url https://pypi.org/simple \
    torch==2.7.1+cpu torchvision==0.22.1

# Install the remaining worker dependencies.
RUN pip install --no-cache-dir \
    --index-url https://pypi.org/simple \
    -r /app/requirements.txt

# Bake model weights into the image so every container starts with them already
# cached. Without this each new container downloads CLIP at runtime, which stalls
# the worker and was a likely trigger for the Kafka heartbeat failures.
ENV HF_HOME=/opt/model-cache/huggingface \
    TORCH_HOME=/opt/model-cache/torch
RUN python -c "import open_clip; open_clip.create_model_and_transforms('ViT-B-32', pretrained='laion2b_s34b_b79k')" \
    && python -c "from torchvision.models import mobilenet_v3_small, MobileNet_V3_Small_Weights; mobilenet_v3_small(weights=MobileNet_V3_Small_Weights.DEFAULT)"

COPY contracts /app/contracts
COPY k8s/dummy-worker/worker.py /app/worker.py

RUN useradd --create-home --uid 10001 appuser \
    && chown -R appuser:appuser /app /opt/model-cache

USER appuser

EXPOSE 8001

CMD ["python", "worker.py"]
