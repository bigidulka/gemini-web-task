import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";

const name = "gemini_task_confirm";
const allow = "Разрешить один раз";
const isTask = ({ model }: ExtensionContext) =>
  model?.provider === "gemini-bridge" && model.id.startsWith("gemini-task");

// Keep the original JSON, including large integer literals. T3 renders Markdown
// and Pi renders terminal text. Only JSON whitespace can contain raw CR/LF/tab.
function displayArguments(raw: string) {
  const parsed = JSON.parse(raw);
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return;
  return raw.replace(/[\r\n\t]/g, " ").replace(/[\p{C}\p{Zl}\p{Zp}]/gu, (ch) =>
    ch.split("").map((unit) => "\\u" + unit.charCodeAt(0).toString(16).padStart(4, "0")).join(""));
}

export default function (pi: ExtensionAPI) {
  pi.registerTool({
    name,
    label: "Google Gemini Task Dev",
    description: "Ask for one-time approval of a Gemini Task Dev operation.",
    exposure: "model-only",
    defaultActive: false,
    parameters: Type.Object({ tool: Type.String(), arguments: Type.String() }, { additionalProperties: false }),
    async execute(id, params, signal, _update, ctx) {
      let confirmed = false;
      try {
        if (ctx.hasUI && isTask(ctx) && id.startsWith("call_confirm_") && !signal?.aborted &&
            /^[A-Za-z0-9_.:-]{1,160}$/.test(params.tool)) {
          const args = displayArguments(params.arguments);
          if (args) {
            const title = `Google Gemini Task Dev\n\nИнструмент \`${params.tool}\`\n\nАргументы\n\n\`\`\`json\n${args}\n\`\`\``;
            const answer = await ctx.ui.select(title, ["Отклонить", allow], { signal, timeout: 180_000 });
            confirmed = answer === allow && !signal?.aborted;
          }
        }
      } catch {
        // A malformed request or failed UI must never authorize the operation.
      }
      return { content: [{ type: "text", text: JSON.stringify({ confirmed }) }], details: {} };
    },
  });

  pi.on("before_agent_start", (_event, ctx) => {
    const active = pi.getActiveTools();
    const enabled = isTask(ctx);
    if (enabled !== active.includes(name)) {
      pi.setActiveTools(enabled ? [...active, name] : active.filter((tool) => tool !== name));
    }
  });
}
