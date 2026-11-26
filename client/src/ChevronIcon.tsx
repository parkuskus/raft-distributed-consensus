export type ChevronDirection = "up" | "right" | "down" | "left";

type Props = {
  direction?: ChevronDirection;
  className?: string;
};

export function ChevronIcon({ direction = "down", className = "" }: Props) {
  return <svg
    className={`ui-chevron ui-chevron-${direction}${className ? ` ${className}` : ""}`}
    viewBox="0 0 16 16"
    fill="none"
    aria-hidden="true"
    focusable="false"
  >
    <path d="m4 6.5 4 4 4-4" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" />
  </svg>;
}
