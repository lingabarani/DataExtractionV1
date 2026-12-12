import React from "react";

type BadgeTone = "ok" | "warn" | "error" | "neutral";

const TONE_CLASSES: Record<BadgeTone, string> = {
  ok: "bg-emerald-50 text-emerald-700 ring-1 ring-inset ring-emerald-600/20",
  warn: "bg-amber-50 text-amber-800 ring-1 ring-inset ring-amber-600/20",
  error: "bg-rose-50 text-rose-700 ring-1 ring-inset ring-rose-600/20",
  neutral: "bg-slate-100 text-slate-700 ring-1 ring-inset ring-slate-500/20",
};

interface StatusBadgeProps {
  label: string;
  tone?: BadgeTone;
}

export function StatusBadge({ label, tone = "neutral" }: StatusBadgeProps) {
  return (
    <span
      className={`inline-flex items-center rounded-full px-2.5 py-0.5 text-xs font-medium ${TONE_CLASSES[tone]}`}
    >
      {label}
    </span>
  );
}
