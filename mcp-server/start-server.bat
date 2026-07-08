@echo off
rem Rashinban for AI - MCPサーバー起動（ダブルクリックで常駐開始）
rem このウィンドウが開いている間、サーバーは動いています。閉じると停止します。
cd /d "%~dp0"
title Rashinban MCP Server (http://127.0.0.1:3766/mcp)
node server.js
echo.
echo サーバーが終了しました。エラーが出ていないか上のログを確認してください。
pause
