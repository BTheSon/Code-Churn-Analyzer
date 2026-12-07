import { useMemo } from 'react'
import { RotateCcwIcon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Field, FieldGroup, FieldLabel } from '@/components/ui/field'
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group'
import { Combobox, type ComboboxOption } from '@/shared/components/Combobox'
import type { Repository } from '@/domain/models'
import { RANGE_PRESETS, type DashboardFilters } from '../model/filterLogic'
import type { DashboardFilterActions } from '../model/useDashboardFilters'
import { formatWeek } from '@/shared/lib/weeks'

export function FilterBar({
  filters,
  repositories,
  weekOptions,
  activePreset,
  actions,
  disabled,
}: {
  filters: DashboardFilters
  repositories: Repository[]
  weekOptions: string[]
  activePreset: number | null
  actions: DashboardFilterActions
  disabled?: boolean
}) {
  const repositoryOptions = useMemo<ComboboxOption[]>(
    () =>
      repositories.map((repo) => ({
        value: repo.repoId,
        label: repo.displayName,
        description: repo.repoId,
      })),
    [repositories],
  )

  const weekSelectOptions = useMemo<ComboboxOption[]>(
    () =>
      weekOptions.map((week) => ({
        value: week,
        label: formatWeek(week),
      })),
    [weekOptions],
  )

  const riskWeekOptions = useMemo<ComboboxOption[]>(
    () =>
      weekOptions
        .filter(
          (week) => week >= filters.fromWeek && week <= filters.toWeek,
        )
        .map((week) => ({
          value: week,
          label: formatWeek(week),
        })),
    [filters.fromWeek, filters.toWeek, weekOptions],
  )

  return (
    <section
      aria-label="Bộ lọc dữ liệu"
      className="flex flex-col gap-3 rounded-xl border bg-card p-3 xl:flex-row xl:items-end xl:justify-between"
    >
      <FieldGroup className="flex-row flex-wrap items-end gap-2">
        <Field className="w-[220px]">
          <FieldLabel htmlFor="repository-filter">Repository</FieldLabel>
          <Combobox
            id="repository-filter"
            options={repositoryOptions}
            value={filters.repoId}
            onChange={actions.selectRepository}
            placeholder="Chọn repository"
            searchPlaceholder="Tìm repository..."
            disabled={disabled}
          />
        </Field>

        <Field className="w-[170px]">
          <FieldLabel htmlFor="from-week-filter">Từ tuần</FieldLabel>
          <Combobox
            id="from-week-filter"
            options={weekSelectOptions}
            value={filters.fromWeek}
            onChange={actions.selectFromWeek}
            placeholder="Từ tuần"
            searchPlaceholder="Tìm tuần..."
            disabled={disabled}
          />
        </Field>

        <Field className="w-[170px]">
          <FieldLabel htmlFor="to-week-filter">Đến tuần</FieldLabel>
          <Combobox
            id="to-week-filter"
            options={weekSelectOptions}
            value={filters.toWeek}
            onChange={actions.selectToWeek}
            placeholder="Đến tuần"
            searchPlaceholder="Tìm tuần..."
            disabled={disabled}
          />
        </Field>

        <Field className="w-[190px]">
          <FieldLabel htmlFor="risk-week-filter">Tuần xem rủi ro</FieldLabel>
          <Combobox
            id="risk-week-filter"
            options={riskWeekOptions}
            value={filters.riskWeek}
            onChange={actions.selectRiskWeek}
            placeholder="Chọn tuần"
            searchPlaceholder="Tìm tuần..."
            disabled={disabled}
          />
        </Field>
      </FieldGroup>

      <div className="flex flex-wrap items-end gap-2">
        <Field className="w-auto">
          <FieldLabel>Khoảng nhanh</FieldLabel>
          <ToggleGroup
            type="single"
            variant="outline"
            size="sm"
            value={activePreset ? String(activePreset) : ''}
            onValueChange={(value) => {
              if (value) actions.applyPreset(Number(value))
            }}
            aria-label="Khoảng tuần nhanh"
          >
            {RANGE_PRESETS.map((preset) => (
              <ToggleGroupItem key={preset} value={String(preset)}>
                {preset} tuần
              </ToggleGroupItem>
            ))}
          </ToggleGroup>
        </Field>

        <Button
          variant="ghost"
          size="sm"
          onClick={actions.reset}
          disabled={disabled}
        >
          <RotateCcwIcon data-icon="inline-start" />
          Đặt lại
        </Button>
      </div>
    </section>
  )
}
