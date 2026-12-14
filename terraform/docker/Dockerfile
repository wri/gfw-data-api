FROM globalforestwatch/terraform:v0.13.3

# Adds the buildx plugin, which terraform/scripts/buildx_push.sh uses to
# build multi-arch images. The base image is amd64, so is the plugin.
RUN mkdir -p /root/.docker/cli-plugins \
  && curl -fsSL "https://github.com/docker/buildx/releases/download/v0.36.1/buildx-v0.36.1.linux-amd64" \
    -o /root/.docker/cli-plugins/docker-buildx \
  && chmod +x /root/.docker/cli-plugins/docker-buildx
