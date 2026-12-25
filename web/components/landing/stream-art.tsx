"use client";

/**
 * The landing page's picture: many senders flow into one room and out again to everyone in it, printed in the Silicon
 * mark's two shapes, coral dots on the way in and blue squares on the way out. Decoration only. It rests while off
 * screen or in a hidden tab, and is a still print for people who ask for less motion.
 */
import { useEffect, useRef } from "react";

const LANES = 6;
/** Fast enough for a slow drift, and half the work of every frame. */
const FRAME_MS = 32;
/** Accounts' sunset: --silicon-mark-2-from through to --accent. */
const SUNSET = ["#FF8F7A", "#F0709A", "#B565DE", "#6F63F2", "#3460F0"];

const smooth = (value: number, from: number, to: number) => {
  const x = Math.max(0, Math.min(1, (value - from) / (to - from)));
  return x * x * (3 - 2 * x);
};

export function StreamArt({ className }: { className?: string }) {
  const ref = useRef<HTMLCanvasElement>(null);
  useEffect(() => {
    const canvas = ref.current;
    const context = canvas?.getContext("2d");
    if (!canvas || !context) return;
    const reduced = window.matchMedia("(prefers-reduced-motion: reduce)");
    let cell = 10;
    let columns = 0;
    let rows = 0;
    let ink = new Float32Array(0);
    let clock = 0;
    let drawn = 0;
    let frame = 0;
    let onScreen = false;

    const draw = () => {
      ink.fill(0);
      for (let x = 0; x < columns; x++) {
        const u = (x + 0.5) / columns;
        const spread = smooth(Math.abs(u * 2 - 1), 0, 0.95);
        for (let lane = 0; lane < LANES; lane++) {
          const offset = (lane / (LANES - 1)) * 2 - 1;
          const y = rows * (0.5 + 0.38 * offset * spread + 0.06 * spread * Math.sin(u * 7 + lane * 1.9 + clock * 0.4));
          const half = rows * (0.045 + 0.03 * (1 - spread));
          // Frames on their way: crests that travel from the senders to the room and on.
          const crest = Math.max(0, Math.sin(u * 17 - clock * 1.7 + lane * 2.3));
          const strength = 0.2 + 0.8 * crest * crest;
          for (let row = Math.max(0, Math.floor(y - half * 2.2)); row <= Math.min(rows - 1, Math.ceil(y + half * 2.2)); row++) {
            const away = (row + 0.5 - y) / half;
            ink[row * columns + x]! += strength * Math.exp(-away * away);
          }
        }
      }
      context.clearRect(0, 0, canvas.clientWidth, canvas.clientHeight);
      context.beginPath();
      for (let x = 0; x < columns; x++) {
        const corner = 0.5 - 0.42 * smooth((x + 0.5) / columns, 0.44, 0.56);
        for (let row = 0; row < rows; row++) {
          const size = cell * 0.9 * Math.sqrt(Math.min(1, ink[row * columns + x]!));
          if (size < 1.2) continue;
          const inset = (cell - size) / 2;
          context.roundRect(x * cell + inset, row * cell + inset, size, size, size * corner);
        }
      }
      context.fill();
    };

    const tick = (now: number) => {
      frame = requestAnimationFrame(tick);
      if (now - drawn < FRAME_MS) return;
      clock += Math.min(100, now - drawn) / 1000;
      drawn = now;
      draw();
    };
    const play = () => {
      cancelAnimationFrame(frame);
      if (onScreen && !document.hidden && !reduced.matches) frame = requestAnimationFrame(tick);
    };

    const resize = new ResizeObserver(() => {
      const ratio = Math.min(2, window.devicePixelRatio);
      const { clientWidth: width, clientHeight: height } = canvas;
      canvas.width = Math.round(width * ratio);
      canvas.height = Math.round(height * ratio);
      context.setTransform(ratio, 0, 0, ratio, 0, 0);
      cell = width < 640 ? 6 : width < 1100 ? 8 : 10;
      columns = Math.ceil(width / cell);
      rows = Math.ceil(height / cell);
      ink = new Float32Array(columns * rows);
      const sunset = context.createLinearGradient(0, 0, width, 0);
      SUNSET.forEach((colour, index) => sunset.addColorStop(index / (SUNSET.length - 1), colour));
      context.fillStyle = sunset;
      draw();
    });
    resize.observe(canvas);
    const seen = new IntersectionObserver(([entry]) => {
      onScreen = !!entry?.isIntersecting;
      play();
    });
    seen.observe(canvas);
    reduced.addEventListener("change", play);
    document.addEventListener("visibilitychange", play);
    return () => {
      cancelAnimationFrame(frame);
      resize.disconnect();
      seen.disconnect();
      reduced.removeEventListener("change", play);
      document.removeEventListener("visibilitychange", play);
    };
  }, []);
  return <canvas ref={ref} className={className} aria-hidden="true" />;
}
