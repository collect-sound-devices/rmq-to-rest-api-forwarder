# AGENTS Guidelines for the current repository

## General
Before starting any task, read `../.github/.agents/AGENTS.md` if it exists and follow its instructions.
If and only if `../.github/.agents/AGENTS.md` does not exist, read `../.agents/AGENTS.md` if it exists and follow its instructions.

## Project
- .NET 10 Worker Service (Projects/RmqToRestApiForwarder) that forwards RabbitMQ messages to the AudioDeviceRepoServer REST API.
- Follow existing C# style, dependency injection, options binding from appsettings sections (ConfigurationRecords.cs), and nullable annotations.
- Keep the RabbitMQ message contract (Contracts/MessageFields.cs) compatible with the producers: WinSoundScanner and LinuxSoundScanner.
- Keep forwarded requests compatible with the AudioDeviceRepoServer REST API; do not change its contract from here.
- Preserve delivery semantics unless the task changes them: ack a message only after it is forwarded, republished to the retry queue (TTL dead-lettering back to the main queue), moved to the failed queue, or superseded by debouncing; keep retry and debouncing behavior and the queue topology declarations.
- When adding or renaming settings, update appsettings.json, appsettings.Docker.json, deploy-via-docker/docker-compose.yml (`RabbitMQ__*` environment variables) and README.md.
- When changing forwarding, retry or debouncing behavior, update the README sections "Message Forwarding Pattern & Debouncing" and "Functions", and the diagrams if affected.
- Keep credentials and secrets out of committed files and logs.

## Verification
- Build prerequisites: `git submodule update --init --recursive` (msbuildLib).
- Build: dotnet build RmqToRestApiForwarder.sln
- Docker image (when relevant): docker build -f Projects/RmqToRestApiForwarder/Dockerfile .
- Report checks actually run and any failures.
