FROM globalforestwatch/terraform:v0.13.3

# The base image ships a docker CLI with no buildx plugin. Terraform builds
# the pixETL Batch image as a multi-arch (amd64 + arm64) manifest with
# `docker buildx build --platform ... --push` (terraform/scripts/
# buildx_push.sh), talking to the host's Docker daemon over the mounted
# socket, so this installs the buildx plugin.
#
# The base image is amd64 so pin the buildx binary to linux-amd64 to match
RUN mkdir -p /root/.docker/cli-plugins \
  && curl -fsSL "https://github.com/docker/buildx/releases/download/v0.36.1/buildx-v0.36.1.linux-amd64" \
    -o /root/.docker/cli-plugins/docker-buildx \
  && chmod +x /root/.docker/cli-plugins/docker-buildx
