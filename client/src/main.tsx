import { StrictMode } from "react";
import { createRoot } from "react-dom/client";

function App() {
  return <main>IF3130 Raft client scaffold</main>;
}

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
