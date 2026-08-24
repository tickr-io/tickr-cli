import { useMemo } from 'react';
import hljs from 'highlight.js/lib/core';
import json from 'highlight.js/lib/languages/json';
import nix from 'highlight.js/lib/languages/nix';

hljs.registerLanguage('json', json);
hljs.registerLanguage('nix', nix);

type SourceLanguage = 'nickel' | 'json';

/**
 * Syntax-highlights retained source without reshaping it. Nickel uses the Nix
 * grammar because the DSL is Nix-flavoured; JSON uses its native grammar.
 * `hljs.highlight` escapes input, so the produced markup is safe to inject.
 */
export function SyntaxBlock({
  code,
  language = 'nickel',
}: {
  code: string;
  language?: SourceLanguage;
}) {
  const grammar = language === 'json' ? 'json' : 'nix';
  const html = useMemo(() => hljs.highlight(code, { language: grammar }).value, [code, grammar]);

  return (
    <pre className={`pre source-code ${language === 'json' ? 'json-src' : 'ncl-src'}`}>
      <code
        className={`hljs language-${grammar}`}
        dangerouslySetInnerHTML={{ __html: html }}
      />
    </pre>
  );
}
