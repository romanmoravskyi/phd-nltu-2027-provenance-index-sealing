# Multi-machine rig: the driver image (load generator and harness). It saves installing .NET, PowerShell and
# Python by hand on the driver machine.
#   * .NET SDK 8.0: the load driver (src/experiments/shared/load-driver) targets net8.0. The SDK image also
#     ships PowerShell 7 as pwsh.
#   * Docker CLI with the compose plugin, from Docker's own Debian repository: the harness resets the
#     service and worker machines with docker -H ssh://<user>@<host> compose ... and reads TaskManager logs
#     with docker -H ... logs.
#   * OpenSSH client for those ssh:// Docker hosts (the key comes from the mounted ~/.ssh).
#   * python3 (Debian package, standard library only, no pip): the harness runs Analyze-EpisodeSeal.py after
#     every repetition. Installed by name because the .NET SDK base image does not promise to ship Python.
FROM mcr.microsoft.com/dotnet/sdk:8.0

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl gnupg openssh-client procps python3 \
 && install -m 0755 -d /etc/apt/keyrings \
 && curl -fsSL https://download.docker.com/linux/debian/gpg -o /etc/apt/keyrings/docker.asc \
 && chmod a+r /etc/apt/keyrings/docker.asc \
 && . /etc/os-release \
 && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/debian ${VERSION_CODENAME} stable" \
      > /etc/apt/sources.list.d/docker.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends docker-ce-cli docker-compose-plugin \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /work
ENTRYPOINT ["pwsh", "-NoLogo"]
