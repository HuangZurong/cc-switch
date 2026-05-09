import { useState } from "react";
import { useTranslation } from "react-i18next";
import { Plus, Trash2 } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Switch } from "@/components/ui/switch";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Separator } from "@/components/ui/separator";
import type { RetryConfig, RetryRule, RetryMatchMode } from "@/types";

interface RetryConfigPanelProps {
  config: RetryConfig;
  onChange: (config: RetryConfig) => void;
}

const DEFAULT_RULE: RetryRule = {
  id: "",
  name: "",
  enabled: true,
  statusCodes: [],
  keywords: [],
  useRegex: false,
  matchMode: "any",
};

export function RetryConfigPanel({ config, onChange }: RetryConfigPanelProps) {
  const { t } = useTranslation();
  const [editingRule, setEditingRule] = useState<RetryRule | null>(null);

  const updateConfig = (updates: Partial<RetryConfig>) => {
    onChange({ ...config, ...updates });
  };

  const updateRule = (index: number, updates: Partial<RetryRule>) => {
    const newRules = [...config.rules];
    newRules[index] = { ...newRules[index], ...updates };
    updateConfig({ rules: newRules });
  };

  const addRule = () => {
    const newRule: RetryRule = {
      ...DEFAULT_RULE,
      id: `custom-${Date.now()}`,
      name: "新规则",
    };
    updateConfig({ rules: [...config.rules, newRule] });
    setEditingRule(newRule);
  };

  const deleteRule = (index: number) => {
    const newRules = config.rules.filter((_, i) => i !== index);
    updateConfig({ rules: newRules });
  };

  return (
    <div className="space-y-6">
      <Card>
        <CardHeader>
          <CardTitle>基础设置</CardTitle>
          <CardDescription>
            配置同Provider重试的基本参数
          </CardDescription>
        </CardHeader>
        <CardContent className="space-y-4">
          <div className="flex items-center justify-between">
            <Label htmlFor="retry-enabled">启用重试</Label>
            <Switch
              id="retry-enabled"
              checked={config.enabled}
              onCheckedChange={(enabled) => updateConfig({ enabled })}
            />
          </div>

          <div className="space-y-2">
            <Label htmlFor="max-retries">最大重试次数</Label>
            <Input
              id="max-retries"
              type="number"
              min={1}
              max={10}
              value={config.maxRetries}
              onChange={(e) =>
                updateConfig({ maxRetries: parseInt(e.target.value) || 3 })
              }
              disabled={!config.enabled}
            />
          </div>

          <div className="space-y-2">
            <Label htmlFor="initial-delay">初始延迟 (毫秒)</Label>
            <Input
              id="initial-delay"
              type="number"
              min={100}
              max={30000}
              value={config.initialDelayMs}
              onChange={(e) =>
                updateConfig({ initialDelayMs: parseInt(e.target.value) || 1000 })
              }
              disabled={!config.enabled}
            />
          </div>

          <div className="space-y-2">
            <Label htmlFor="max-delay">最大延迟 (毫秒)</Label>
            <Input
              id="max-delay"
              type="number"
              min={1000}
              max={60000}
              value={config.maxDelayMs}
              onChange={(e) =>
                updateConfig({ maxDelayMs: parseInt(e.target.value) || 10000 })
              }
              disabled={!config.enabled}
            />
          </div>

          <div className="space-y-2">
            <Label htmlFor="backoff-multiplier">退避倍数</Label>
            <Input
              id="backoff-multiplier"
              type="number"
              min={1}
              max={5}
              step={0.1}
              value={config.backoffMultiplier}
              onChange={(e) =>
                updateConfig({
                  backoffMultiplier: parseFloat(e.target.value) || 2.0,
                })
              }
              disabled={!config.enabled}
            />
          </div>
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <div className="flex items-center justify-between">
            <div>
              <CardTitle>重试规则</CardTitle>
              <CardDescription>
                配置哪些错误需要重试
              </CardDescription>
            </div>
            <Button
              size="sm"
              onClick={addRule}
              disabled={!config.enabled}
            >
              <Plus className="h-4 w-4 mr-2" />
              添加规则
            </Button>
          </div>
        </CardHeader>
        <CardContent>
          <div className="space-y-4">
            {config.rules.map((rule, index) => (
              <Card key={rule.id} className="border-2">
                <CardContent className="pt-6">
                  <div className="space-y-4">
                    <div className="flex items-center justify-between">
                      <div className="flex items-center gap-4 flex-1">
                        <Switch
                          checked={rule.enabled}
                          onCheckedChange={(enabled) =>
                            updateRule(index, { enabled })
                          }
                          disabled={!config.enabled}
                        />
                        <Input
                          value={rule.name}
                          onChange={(e) =>
                            updateRule(index, { name: e.target.value })
                          }
                          placeholder="规则名称"
                          disabled={!config.enabled}
                          className="flex-1"
                        />
                      </div>
                      <Button
                        variant="ghost"
                        size="icon"
                        onClick={() => deleteRule(index)}
                        disabled={!config.enabled}
                      >
                        <Trash2 className="h-4 w-4" />
                      </Button>
                    </div>

                    <div className="space-y-2">
                      <Label>HTTP 状态码 (逗号分隔)</Label>
                      <Input
                        value={rule.statusCodes.join(", ")}
                        onChange={(e) => {
                          const codes = e.target.value
                            .split(",")
                            .map((s) => parseInt(s.trim()))
                            .filter((n) => !isNaN(n));
                          updateRule(index, { statusCodes: codes });
                        }}
                        placeholder="例如: 403, 429, 503"
                        disabled={!config.enabled || !rule.enabled}
                      />
                    </div>

                    <div className="space-y-2">
                      <Label>关键词 (每行一个)</Label>
                      <textarea
                        className="w-full min-h-[100px] px-3 py-2 text-sm border rounded-md"
                        value={rule.keywords.join("\n")}
                        onChange={(e) => {
                          const keywords = e.target.value
                            .split("\n")
                            .map((s) => s.trim())
                            .filter((s) => s.length > 0);
                          updateRule(index, { keywords });
                        }}
                        placeholder="temporarily&#10;suspended&#10;rate limit"
                        disabled={!config.enabled || !rule.enabled}
                      />
                    </div>

                    <div className="flex items-center gap-4">
                      <div className="flex items-center gap-2">
                        <Switch
                          checked={rule.useRegex}
                          onCheckedChange={(useRegex) =>
                            updateRule(index, { useRegex })
                          }
                          disabled={!config.enabled || !rule.enabled}
                        />
                        <Label>使用正则表达式</Label>
                      </div>

                      <Separator orientation="vertical" className="h-6" />

                      <div className="flex items-center gap-2">
                        <Label>匹配模式:</Label>
                        <Select
                          value={rule.matchMode}
                          onValueChange={(matchMode: RetryMatchMode) =>
                            updateRule(index, { matchMode })
                          }
                          disabled={!config.enabled || !rule.enabled}
                        >
                          <SelectTrigger className="w-[120px]">
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent>
                            <SelectItem value="any">任意一个</SelectItem>
                            <SelectItem value="all">所有</SelectItem>
                          </SelectContent>
                        </Select>
                      </div>
                    </div>
                  </div>
                </CardContent>
              </Card>
            ))}

            {config.rules.length === 0 && (
              <div className="text-center py-8 text-muted-foreground">
                暂无重试规则,点击"添加规则"创建
              </div>
            )}
          </div>
        </CardContent>
      </Card>
    </div>
  );
}
