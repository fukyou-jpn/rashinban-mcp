/**
 * 設定ファイル管理（config.json）
 * - 認証トークン
 * - 許可する Chrome 拡張 ID リスト
 */

import { readFileSync, writeFileSync, existsSync } from 'fs';
import { join, dirname } from 'path';
import { fileURLToPath } from 'url';
import { randomBytes } from 'crypto';

const __dirname = dirname(fileURLToPath(import.meta.url));
export const CONFIG_PATH = join(__dirname, 'config.json');

export function loadConfig() {
  if (!existsSync(CONFIG_PATH)) {
    const config = {
      token: randomBytes(32).toString('hex'),
      allowedExtensionIds: [],
    };
    saveConfig(config);
    return config;
  }
  try {
    return JSON.parse(readFileSync(CONFIG_PATH, 'utf-8'));
  } catch {
    throw new Error(`config.json の読み込みに失敗しました: ${CONFIG_PATH}`);
  }
}

export function saveConfig(config) {
  writeFileSync(CONFIG_PATH, JSON.stringify(config, null, 2) + '\n', 'utf-8');
}
