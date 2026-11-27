import { useEffect, useRef, useState } from 'react'
import SuggestionCard from './SuggestionCard'

export type ChatRole = 'user' | 'assistant'

export interface SuggestionItem {
  kind: 'suggestion'
  campo: string
  valorAtual: string | null
  valorCorreto: number
  justificativa: string
  applied: boolean | null  // null = pending, true = aceito, false = rejeitado
}

export interface TextItem {
  kind: 'text'
  role: ChatRole
  content: string
}

export type ChatItem = TextItem | SuggestionItem

interface Props {
  isOpen: boolean
  onClose: () => void
  documentName: string
  tipoEntidade: string
  periodo: string
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  contextSnapshot: any
  messages: ChatItem[]
  setMessages: React.Dispatch<React.SetStateAction<ChatItem[]>>
  // Returns true if applied successfully
  onApplySuggestion: (campo: string, valorCorreto: number, justificativa: string) => Promise<boolean>
  // Get current value of a field (path) — used to show "from → to" in card
  getFieldValue: (campo: string) => string
  readOnly: boolean  // doc finalizado → não permite aplicar
}

const SUGGESTED_PROMPTS = [
  'Por que o lucro líquido tem esse valor?',
  'O balanço fecha (Ativo = Passivo + PL)?',
  'Quais campos têm baixa confiança?',
  'Mostre a fonte do total do Ativo Circulante.',
]

export default function ChatDrawer({
  isOpen, onClose, documentName, tipoEntidade, periodo,
  contextSnapshot, messages, setMessages, onApplySuggestion, getFieldValue, readOnly,
}: Props) {
  const [input, setInput] = useState('')
  const [streaming, setStreaming] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const scrollRef = useRef<HTMLDivElement>(null)
  const abortRef = useRef<AbortController | null>(null)

  // Auto-scroll
  useEffect(() => {
    if (scrollRef.current) {
      scrollRef.current.scrollTop = scrollRef.current.scrollHeight
    }
  }, [messages, streaming])

  // Foco no input quando abrir
  const inputRef = useRef<HTMLTextAreaElement>(null)
  useEffect(() => {
    if (isOpen && inputRef.current) {
      inputRef.current.focus()
    }
  }, [isOpen])

  async function send(userText: string) {
    if (!userText.trim() || streaming) return
    setError(null)

    const userMsg: TextItem = { kind: 'text', role: 'user', content: userText }
    const assistantMsg: TextItem = { kind: 'text', role: 'assistant', content: '' }
    setMessages(prev => [...prev, userMsg, assistantMsg])
    setInput('')
    setStreaming(true)

    // Histórico em formato API: só text items, sem sugestões
    const historyForApi = [...messages, userMsg]
      .filter((m): m is TextItem => m.kind === 'text')
      .map(m => ({ role: m.role, content: m.content }))

    const ac = new AbortController()
    abortRef.current = ac

    try {
      const r = await fetch('/api/chat', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          document_name: documentName,
          tipo_entidade: tipoEntidade,
          periodo,
          messages: historyForApi,
          context_snapshot: contextSnapshot,
        }),
        signal: ac.signal,
      })

      if (!r.ok || !r.body) {
        const detail = await r.text().catch(() => '')
        throw new Error(`Erro ${r.status}: ${detail || 'falha no chat'}`)
      }

      const reader = r.body.getReader()
      const decoder = new TextDecoder()
      let buffer = ''

      while (true) {
        const { value, done } = await reader.read()
        if (done) break
        buffer += decoder.decode(value, { stream: true })

        // Parse SSE: eventos separados por \n\n
        const events = buffer.split('\n\n')
        buffer = events.pop() ?? ''  // último (incompleto) volta pro buffer

        for (const evtRaw of events) {
          const line = evtRaw.trim()
          if (!line.startsWith('data:')) continue
          const payload = line.slice(5).trim()
          if (!payload) continue
          let evt: { type: string; content?: string; name?: string; args?: Record<string, unknown>; message?: string }
          try {
            evt = JSON.parse(payload)
          } catch {
            continue
          }

          if (evt.type === 'token' && evt.content) {
            setMessages(prev => {
              const next = [...prev]
              const last = next[next.length - 1]
              if (last && last.kind === 'text' && last.role === 'assistant') {
                next[next.length - 1] = { ...last, content: last.content + evt.content }
              }
              return next
            })
          } else if (evt.type === 'tool_call' && evt.name === 'propose_correction' && evt.args) {
            const campo = String(evt.args.campo ?? '')
            const valorCorreto = Number(evt.args.valor_correto)
            const justificativa = String(evt.args.justificativa ?? '')
            if (campo && !Number.isNaN(valorCorreto)) {
              const valorAtual = getFieldValue(campo)
              setMessages(prev => [...prev, {
                kind: 'suggestion',
                campo,
                valorAtual: valorAtual || null,
                valorCorreto,
                justificativa,
                applied: null,
              }])
            }
          } else if (evt.type === 'error') {
            throw new Error(evt.message ?? 'Erro no agente')
          } else if (evt.type === 'done') {
            // noop
          }
        }
      }
    } catch (e) {
      if ((e as { name?: string })?.name === 'AbortError') {
        // user cancelou — ok
      } else {
        const msg = e instanceof Error ? e.message : 'Erro desconhecido'
        setError(msg)
        // Remove o último assistant vazio se nada chegou
        setMessages(prev => {
          const last = prev[prev.length - 1]
          if (last?.kind === 'text' && last.role === 'assistant' && last.content === '') {
            return prev.slice(0, -1)
          }
          return prev
        })
      }
    } finally {
      setStreaming(false)
      abortRef.current = null
    }
  }

  function handleAccept(idx: number, item: SuggestionItem) {
    onApplySuggestion(item.campo, item.valorCorreto, item.justificativa).then(ok => {
      setMessages(prev => prev.map((m, i) => i === idx ? { ...item, applied: ok } : m))
    })
  }

  function handleReject(idx: number, item: SuggestionItem) {
    setMessages(prev => prev.map((m, i) => i === idx ? { ...item, applied: false } : m))
  }

  function clearConversation() {
    if (streaming && abortRef.current) abortRef.current.abort()
    setMessages([])
    setError(null)
  }

  function handleKeyDown(e: React.KeyboardEvent<HTMLTextAreaElement>) {
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault()
      send(input)
    }
  }

  // Drawer slide
  return (
    <>
      {/* Backdrop sutil (não bloqueia, só foca atenção) */}
      {isOpen && (
        <div
          className="fixed inset-0 z-30 bg-black/5"
          onClick={onClose}
          aria-hidden
        />
      )}

      <aside
        className={`fixed right-0 top-0 h-screen w-[400px] bg-white border-l border-gray-200 shadow-xl z-40 flex flex-col transform transition-transform ${
          isOpen ? 'translate-x-0' : 'translate-x-full'
        }`}
        aria-hidden={!isOpen}
      >
        {/* Header */}
        <div className="shrink-0 px-4 py-3 border-b border-gray-100 flex items-center justify-between bg-gradient-to-r from-blue-600 to-indigo-600 text-white">
          <div className="flex items-center gap-2 min-w-0">
            <svg className="w-5 h-5 shrink-0" fill="none" stroke="currentColor" viewBox="0 0 24 24">
              <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={1.8} d="M8 10h.01M12 10h.01M16 10h.01M9 16H5a2 2 0 01-2-2V6a2 2 0 012-2h14a2 2 0 012 2v8a2 2 0 01-2 2h-5l-5 5v-5z" />
            </svg>
            <div className="min-w-0">
              <div className="text-sm font-semibold">Assistente IA</div>
              <div className="text-[10px] text-blue-100 truncate">
                {tipoEntidade || 'doc'} · {periodo ? periodo.substring(0, 10) : '—'}
              </div>
            </div>
          </div>
          <div className="flex items-center gap-1 shrink-0">
            {messages.length > 0 && (
              <button
                onClick={clearConversation}
                className="text-[11px] px-2 py-1 rounded hover:bg-white/10 transition-colors"
                title="Limpar conversa"
              >
                Limpar
              </button>
            )}
            <button
              onClick={onClose}
              className="w-7 h-7 flex items-center justify-center rounded hover:bg-white/10 transition-colors"
              title="Fechar"
            >
              <svg className="w-4 h-4" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M6 18L18 6M6 6l12 12" />
              </svg>
            </button>
          </div>
        </div>

        {/* Messages */}
        <div ref={scrollRef} className="flex-1 overflow-y-auto px-3 py-3 space-y-2.5 bg-gray-50">
          {messages.length === 0 && !streaming && (
            <div className="text-center py-6">
              <div className="inline-flex w-12 h-12 rounded-full bg-blue-100 items-center justify-center mb-3">
                <svg className="w-6 h-6 text-blue-600" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                  <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={1.8} d="M9 12h6m-6 4h6m2 5H7a2 2 0 01-2-2V5a2 2 0 012-2h5.586a1 1 0 01.707.293l5.414 5.414a1 1 0 01.293.707V19a2 2 0 01-2 2z" />
                </svg>
              </div>
              <h3 className="text-sm font-semibold text-gray-900 mb-1">Como posso ajudar?</h3>
              <p className="text-xs text-gray-500 mb-4 px-4 leading-relaxed">
                Posso explicar números, validar balanços e propor correções com base no PDF.
              </p>
              <div className="space-y-1.5 px-1">
                {SUGGESTED_PROMPTS.map(p => (
                  <button
                    key={p}
                    onClick={() => send(p)}
                    className="block w-full text-left text-xs bg-white border border-gray-200 rounded-lg px-3 py-2 hover:border-blue-300 hover:bg-blue-50 transition-colors"
                  >
                    {p}
                  </button>
                ))}
              </div>
            </div>
          )}

          {messages.map((m, i) => {
            if (m.kind === 'suggestion') {
              return (
                <SuggestionCard
                  key={i}
                  campo={m.campo}
                  valorAtual={m.valorAtual}
                  valorCorreto={m.valorCorreto}
                  justificativa={m.justificativa}
                  applied={m.applied}
                  onAccept={() => !readOnly && handleAccept(i, m)}
                  onReject={() => handleReject(i, m)}
                />
              )
            }
            // text item
            const isUser = m.role === 'user'
            return (
              <div key={i} className={`flex ${isUser ? 'justify-end' : 'justify-start'}`}>
                <div className={`max-w-[85%] rounded-2xl px-3 py-2 text-xs leading-relaxed whitespace-pre-wrap ${
                  isUser
                    ? 'bg-blue-600 text-white'
                    : 'bg-white border border-gray-200 text-gray-800'
                }`}>
                  {m.content || (streaming && i === messages.length - 1 ? <TypingDots /> : '')}
                </div>
              </div>
            )
          })}

          {error && (
            <div className="bg-red-50 border border-red-200 text-red-700 text-xs px-3 py-2 rounded-lg">
              {error}
            </div>
          )}

          {readOnly && messages.length > 0 && (
            <div className="text-[10px] text-amber-700 bg-amber-50 border border-amber-200 rounded px-2 py-1">
              Documento finalizado — sugestões não podem ser aplicadas.
            </div>
          )}
        </div>

        {/* Input */}
        <div className="shrink-0 border-t border-gray-200 bg-white p-3">
          <div className="relative">
            <textarea
              ref={inputRef}
              value={input}
              onChange={e => setInput(e.target.value)}
              onKeyDown={handleKeyDown}
              placeholder="Pergunte ou descreva uma correção…"
              rows={2}
              disabled={streaming}
              className="w-full resize-none text-xs bg-gray-50 border border-gray-200 rounded-lg px-3 py-2 pr-9 focus:outline-none focus:border-blue-400 focus:bg-white disabled:opacity-50"
            />
            <button
              onClick={() => send(input)}
              disabled={!input.trim() || streaming}
              className="absolute right-2 bottom-2 w-7 h-7 flex items-center justify-center rounded-md bg-blue-600 text-white disabled:bg-gray-200 disabled:text-gray-400 hover:bg-blue-700 transition-colors"
              title="Enviar (Enter)"
            >
              <svg className="w-3.5 h-3.5" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M12 19V6m0 0l-7 7m7-7l7 7" />
              </svg>
            </button>
          </div>
          <div className="text-[10px] text-gray-400 mt-1.5 px-1">
            IA pode errar. Sempre valide com o PDF.
          </div>
        </div>
      </aside>
    </>
  )
}

function TypingDots() {
  return (
    <span className="inline-flex gap-0.5">
      <span className="w-1 h-1 rounded-full bg-gray-400 animate-pulse [animation-delay:0ms]"></span>
      <span className="w-1 h-1 rounded-full bg-gray-400 animate-pulse [animation-delay:150ms]"></span>
      <span className="w-1 h-1 rounded-full bg-gray-400 animate-pulse [animation-delay:300ms]"></span>
    </span>
  )
}
