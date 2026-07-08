# rashinban-mcp
# Rashinban MCP Server

A local MCP server for integration with **Rashinban for AI**.

## Setup

1. Copy `config.example.json` to `config.json`.
2. Configure `allowedExtensionIds` if needed.
3. Install the dependencies.

```bash
npm install
```

4. Start the server.

```bash
node server.js
```

## Notes

- `config.json` contains runtime configuration and should not be committed.
- `michishirube.json` contains runtime data and should not be committed.
- Sample files are provided as:
  - `config.example.json`
  - `michishirube.example.json`

## Related Project

This repository provides the local MCP server for **Rashinban for AI**.

The Chrome extension is available here:

https://github.com/fukyou-jpn/rashinban-for-ai


-----------------------------------------------------

# Rashinban MCP Server

Rashinban for AI と連携するローカル MCP サーバーです。

## Setup

1. `config.example.json` を `config.json` にコピーします。
2. 必要に応じて `allowedExtensionIds` を設定します。
3. 依存関係をインストールします。

```bash
npm install
```

4. サーバーを起動します。

```bash
node server.js
```

## Notes
config.json と michishirube.json は実行時データを含むため、Git管理しません。

## Related Project

This repository provides the local MCP server for **Rashinban for AI**.

The Chrome extension is available here:

https://github.com/fukyou-jpn/rashinban-for-ai
