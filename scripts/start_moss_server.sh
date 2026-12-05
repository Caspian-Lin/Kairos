#!/usr/bin/env bash
set -eu

moss_host=${MOSS_HOST_DIR:-/mnt/c/Users/28491/Desktop/Lab/LocalAIDeploy/sdcpp}
moss_port=${MOSS_PORT:-17860}
moss_sandbox_dir=$(mktemp -d /tmp/kairos-moss.XXXXXX)
mkdir "$moss_sandbox_dir/models" "$moss_sandbox_dir/loras" "$moss_sandbox_dir/output"
printf '沙箱目录 %s\n' "$moss_sandbox_dir"
cd "$moss_host"
exec ./sd-server.exe \
  --listen-ip 127.0.0.1 --listen-port "$moss_port" \
  --model-dir "$(wslpath -w "$moss_sandbox_dir/models")" \
  --lora-model-dir "$(wslpath -w "$moss_sandbox_dir/loras")" \
  --output-dir "$(wslpath -w "$moss_sandbox_dir/output")" \
  --diffusion-model models/diffusion_models/MOSS-Image-SFT-UD-Q6_K_XL.gguf \
  --llm models/text_encoders/Qwen3.5-9B-Q4_K_M.gguf \
  --vae models/vae/flux2-vae.safetensors \
  --tokenizer models/tokenizers/tokenizer_qwen3.5.json \
  --backend cuda0 --params-backend te=cpu --flash-attn off,diffusion=on \
  --weight-residency-ttl 60 --max-pending-jobs 1 --no-media-view \
  --disable-image-metadata --cfg-scale 3 --sampling-method euler \
  --steps 20 --width 512 --height 512
