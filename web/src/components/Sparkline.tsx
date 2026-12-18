"use client";

import React from "react";

interface SparklineProps {
  values: number[];
  positive?: boolean;
  width?: number;
  height?: number;
  className?: string;
}

export function Sparkline({
  values,
  positive,
  width = 60,
  height = 20,
  className = "w-14 h-5",
}: SparklineProps) {
  if (!values || values.length < 2) {
    return (
      <svg className={className} viewBox={`0 0 ${width} ${height}`}>
        <line
          x1={0}
          y1={height / 2}
          x2={width}
          y2={height / 2}
          stroke="rgb(var(--color-outline-variant))"
          strokeWidth={1}
          strokeDasharray="2 2"
        />
      </svg>
    );
  }

  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = max - min || 1;
  const padY = 2;
  const innerH = height - padY * 2;
  const isUp = positive ?? values[values.length - 1] >= values[0];
  const stroke = isUp ? "rgb(var(--color-tertiary))" : "rgb(var(--color-error))";

  const points = values
    .map((v, i) => {
      const x = (i / (values.length - 1)) * width;
      const y = padY + innerH - ((v - min) / span) * innerH;
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    })
    .join(" ");

  return (
    <svg className={className} viewBox={`0 0 ${width} ${height}`} fill="none">
      <polyline
        points={points}
        stroke={stroke}
        strokeWidth={1.5}
        strokeLinecap="round"
        strokeLinejoin="round"
      />
    </svg>
  );
}
