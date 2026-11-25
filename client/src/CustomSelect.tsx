import { useEffect, useId, useRef, useState, type KeyboardEvent } from "react";

export type SelectOption = { value: string; label: string; detail?: string };

type Props = {
  label: string;
  value: string;
  options: readonly SelectOption[];
  onChange: (value: string) => void;
  disabled?: boolean;
};

export function CustomSelect({ label, value, options, onChange, disabled = false }: Props) {
  const id = useId();
  const rootRef = useRef<HTMLDivElement>(null);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const optionRefs = useRef<Array<HTMLButtonElement | null>>([]);
  const selectedIndex = Math.max(0, options.findIndex((option) => option.value === value));
  const [open, setOpen] = useState(false);
  const [activeIndex, setActiveIndex] = useState(selectedIndex);
  const selected = options[selectedIndex];

  useEffect(() => {
    if (open) optionRefs.current[activeIndex]?.focus();
  }, [open, activeIndex]);

  useEffect(() => {
    if (!open) return;
    const closeOnOutsidePointer = (event: PointerEvent) => {
      if (event.target instanceof Node && !rootRef.current?.contains(event.target)) setOpen(false);
    };
    document.addEventListener("pointerdown", closeOnOutsidePointer);
    return () => document.removeEventListener("pointerdown", closeOnOutsidePointer);
  }, [open]);

  const showAt = (index: number) => {
    if (options.length === 0) return;
    setActiveIndex(Math.max(0, Math.min(options.length - 1, index)));
    setOpen(true);
  };

  const close = (restoreTrigger = true) => {
    setOpen(false);
    if (restoreTrigger) requestAnimationFrame(() => triggerRef.current?.focus());
  };

  const choose = (index: number) => {
    const option = options[index];
    if (!option) return;
    onChange(option.value);
    close();
  };

  const handleTriggerKeyDown = (event: KeyboardEvent<HTMLButtonElement>) => {
    if (event.key === "ArrowDown" || event.key === "ArrowUp") {
      event.preventDefault();
      showAt(selectedIndex);
    } else if (event.key === "Home") {
      event.preventDefault();
      showAt(0);
    } else if (event.key === "End") {
      event.preventDefault();
      showAt(options.length - 1);
    }
  };

  const handleMenuKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    if (event.key === "ArrowDown") {
      event.preventDefault();
      setActiveIndex((index) => (index + 1) % options.length);
    } else if (event.key === "ArrowUp") {
      event.preventDefault();
      setActiveIndex((index) => (index - 1 + options.length) % options.length);
    } else if (event.key === "Home") {
      event.preventDefault();
      setActiveIndex(0);
    } else if (event.key === "End") {
      event.preventDefault();
      setActiveIndex(options.length - 1);
    } else if (event.key === "Escape") {
      event.preventDefault();
      close();
    } else if (event.key === "Tab") {
      setOpen(false);
    }
  };

  return <div className="custom-select" ref={rootRef}>
    <span className="custom-select-label" id={`${id}-label`}>{label}</span>
    <button ref={triggerRef} type="button" className="custom-select-trigger" role="combobox"
      aria-labelledby={`${id}-label`} aria-haspopup="listbox" aria-expanded={open}
      aria-controls={`${id}-listbox`} disabled={disabled} onClick={() => open ? close(false) : showAt(selectedIndex)}
      onKeyDown={handleTriggerKeyDown}>
      <span>{selected?.label ?? "Choose an option"}</span>
      <svg className={`custom-select-chevron${open ? " open" : ""}`} viewBox="0 0 16 16" aria-hidden="true">
        <path d="m4 6 4 4 4-4" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" />
      </svg>
    </button>
    <div className="custom-select-menu" id={`${id}-listbox`} role="listbox" hidden={!open}
      aria-labelledby={`${id}-label`} onKeyDown={handleMenuKeyDown}>
      {options.map((option, index) => <button key={option.value} ref={(element) => { optionRefs.current[index] = element; }}
        type="button" className="custom-select-option" role="option" aria-selected={value === option.value}
        tabIndex={-1} onMouseEnter={() => setActiveIndex(index)} onClick={() => choose(index)}>
        <span className="custom-select-option-copy"><strong>{option.label}</strong>{option.detail && <small>{option.detail}</small>}</span>
        {value === option.value && <span className="custom-select-check" aria-hidden="true">✓</span>}
      </button>)}
    </div>
  </div>;
}
