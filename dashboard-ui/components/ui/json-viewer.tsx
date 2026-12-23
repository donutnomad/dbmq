'use client';

import React from 'react';
import JsonView from '@uiw/react-json-view';
import { cn } from '@/lib/utils';

interface JsonViewerProps {
  data: string;
  collapsed?: number | boolean;
  theme?: 'light' | 'dark';
  className?: string;
}

// 字符串、标点、其余字面量（数字、true、false、null）
const TOKEN = /"[^"\\]*(?:\\.[^"\\]*)*"|[{}[\]:,]|[^\s"{}[\]:,]+/g;

const isOpen = (token?: string) => token === '{' || token === '[';
const isClose = (token?: string) => token === '}' || token === ']';

// 只调整空白，字面量保持原文
function formatTokens(tokens: string[]): string {
  let depth = 0;
  const newline = () => '\n' + '  '.repeat(depth);
  return tokens.map((token, i) => {
    if (isOpen(token)) {
      depth++;
      return isClose(tokens[i + 1]) ? token : token + newline();
    }
    if (isClose(token)) {
      depth--;
      return isOpen(tokens[i - 1]) ? token : newline() + token;
    }
    if (token === ',') return token + newline();
    return token === ':' ? ': ' : token;
  }).join('');
}

// tree 为 null 时以 text 展示。JSON.parse 会改写大整数、高精度小数、1.10 等数字，
// 只有所有数字都与原文一致时才能使用树形视图；树形视图也不支持顶层的标量。
function parseMessage(data: string): { tree: object | null; text: string } {
  const value = JSON.parse(data);
  const tokens = data.match(TOKEN) ?? [];
  const exact = tokens.every(token => !/^[-\d]/.test(token) || String(Number(token)) === token);
  return exact && value !== null && typeof value === 'object'
    ? { tree: value, text: '' }
    : { tree: null, text: formatTokens(tokens) };
}

export function JsonViewer({
  data,
  collapsed = false,
  theme = 'light',
  className
}: JsonViewerProps) {
  const parsed = React.useMemo(() => {
    try {
      return data === '' ? null : parseMessage(data);
    } catch {
      return 'invalid';
    }
  }, [data]);

  if (parsed === null) {
    return (
      <div className={cn("p-4 bg-gray-100 rounded-md", className)}>
        <p className="text-gray-500 text-sm">（空消息体）</p>
      </div>
    );
  }

  if (parsed === 'invalid') {
    return (
      <div className={cn(
        "p-4 bg-red-50 border border-red-200 rounded-md",
        className
      )}>
        <p className="text-red-700 text-sm">无效的 JSON 格式</p>
        <pre className="mt-2 text-xs text-gray-600 overflow-auto">{data}</pre>
      </div>
    );
  }

  if (!parsed.tree) {
    return (
      <pre className={cn(
        "w-full min-w-0 max-w-full overflow-x-auto rounded-md p-4 font-mono text-sm",
        theme === 'dark' ? 'bg-gray-900 text-gray-100' : 'bg-white text-gray-800',
        className
      )}>
        {parsed.text}
      </pre>
    );
  }

  return (
    <div className={cn(
      "json-viewer-container w-full min-w-0 max-w-full overflow-x-auto overflow-y-hidden rounded-md",
      theme === 'dark' ? 'bg-gray-900' : 'bg-white',
      className
    )}>
      <JsonView
        value={parsed.tree}
        collapsed={collapsed}
        style={{
          width: 'max-content',
          minWidth: '100%',
          backgroundColor: theme === 'dark' ? '#1e293b' : '#ffffff',
          padding: '1rem',
          fontSize: '0.875rem',
          fontFamily: 'ui-monospace, monospace',
        }}
        displayDataTypes={false}
        displayObjectSize={true}
        enableClipboard={true}
        shortenTextAfterLength={0}
      >
        {/* displayDataTypes 为 false 时，该组件默认不显示 null */}
        <JsonView.Null render={(props, { type }) => type === 'value' && <span {...props}>null</span>} />
      </JsonView>
    </div>
  );
}
