/**
 * The Silicon Stream mark, in the family of the Silicon Accounts mark (a rounded square beside a circle): the square,
 * then circles that get smaller as they go, frames moving away down a stream. Drawn 11 high, as Accounts draws its own
 * in the shell: an 11px square with 2px corners, the circles 2px apart, in currentColor.
 */
export function StreamMark({ className }: { className?: string }) {
  return (
    <svg className={className} width="37.4" height="11" viewBox="0 0 37.4 11" fill="currentColor" aria-hidden="true" focusable="false">
      <rect width="11" height="11" rx="2" />
      <circle cx="18.5" cy="5.5" r="5.5" />
      <circle cx="29.3" cy="5.5" r="3.3" />
      <circle cx="36" cy="5.5" r="1.4" />
    </svg>
  );
}
