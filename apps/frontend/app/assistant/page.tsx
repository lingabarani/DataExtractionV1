"use client";

import { Bot, Send } from "lucide-react";
import React, { useState } from "react";

import { AIChatResponse, apiClient } from "@/services/api-client";

export default function AssistantPage() {
  const [question, setQuestion] = useState(
    "Find high quality software companies in Texas with verified contacts",
  );
  const [response, setResponse] = useState<AIChatResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!question.trim()) return;
    setLoading(true);
    setError(null);
    try {
      const res = await apiClient.runAiChat(question.trim());
      setResponse(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Assistant query failed");
    } finally {
      setLoading(false);
    }
  };

  return (
      <div className="space-y-6">
        <div>
          <h1 className="text-2xl font-bold text-slate-900">AI Chat &amp; Live Query</h1>
          <p className="text-sm text-slate-600 mt-1">
            Natural-language Live Query &amp; Ollama AI synthesis grounded in PostgreSQL search projections.
          </p>
        </div>

        <form
          onSubmit={(e) => void handleSubmit(e)}
          className="bg-white rounded-xl border border-slate-200 p-4 flex flex-col sm:flex-row gap-3"
        >
          <input
            type="text"
            value={question}
            onChange={(e) => setQuestion(e.target.value)}
            placeholder="Ask a question about US/Mexico master companies..."
            className="flex-1 rounded-lg border border-slate-300 px-3 py-2 text-sm"
          />
          <button
            type="submit"
            disabled={loading}
            className="inline-flex items-center justify-center gap-2 rounded-lg bg-slate-900 text-white px-5 py-2 text-sm font-medium hover:bg-slate-800 disabled:opacity-50"
          >
            <Send className="h-4 w-4" />
            {loading ? "Querying..." : "Ask Assistant"}
          </button>
        </form>

        {error && (
          <div className="rounded-lg bg-rose-50 border border-rose-200 p-3 text-sm text-rose-700">
            {error}
          </div>
        )}

        {response && (
          <div className="space-y-4">
            <div className="bg-white rounded-xl border border-slate-200 p-5 space-y-3">
              <div className="flex items-center justify-between">
                <span className="inline-flex items-center gap-2 text-sm font-semibold text-slate-900">
                  <Bot className="h-4 w-4 text-sky-600" />
                  Grounded Response
                </span>
                <span className="text-xs font-mono text-slate-500">
                  {response.llm_used ? "Ollama + PostgreSQL" : "Deterministic + PostgreSQL"} ·{" "}
                  {response.total_matches} matches
                </span>
              </div>
              <pre className="whitespace-pre-wrap text-sm text-slate-800 font-sans leading-relaxed">
                {response.answer}
              </pre>
            </div>

            <div className="bg-white rounded-xl border border-slate-200 p-4">
              <p className="text-xs font-semibold text-slate-500 uppercase tracking-wide mb-2">
                Translated Structured Live Query Plan
              </p>
              <pre className="text-xs font-mono bg-slate-50 rounded p-3 overflow-x-auto">
                {JSON.stringify(response.query_plan, null, 2)}
              </pre>
            </div>
          </div>
        )}
      </div>
  );
}
