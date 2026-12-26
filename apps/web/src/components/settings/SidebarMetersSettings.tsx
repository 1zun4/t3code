import { T, useGT, Var } from "gt-react";
import { ChevronDownIcon } from "lucide-react";

import { SIDEBAR_METERS, useHiddenSidebarMeters } from "../../hooks/useHiddenSidebarMeters";
import { Button } from "../ui/button";
import { Menu, MenuCheckboxItem, MenuPopup, MenuTrigger } from "../ui/menu";
import { SettingResetButton, SettingsRow } from "./settingsLayout";
import { useSearchableSetting } from "./settingsSearch";

export function SidebarMetersSettings() {
  const gt = useGT();
  const setting = useSearchableSetting();
  const [hidden, setHidden] = useHiddenSidebarMeters();
  const total = SIDEBAR_METERS.length;
  const enabled = total - hidden.length;
  const labels = { usage: gt`Usage`, machines: gt`Machines` };
  return (
    <SettingsRow
      {...setting("sidebar-meters")}
      devicePreference
      description={
        <T>
          Show the limits of your accounts and the load of your machines at the bottom of the
          sidebar. Saved on this device.
        </T>
      }
      resetAction={
        hidden.length > 0 ? (
          <SettingResetButton
            ariaLabel={gt`Show usage and machines`}
            onClick={() => setHidden([])}
          />
        ) : null
      }
      control={
        <Menu>
          <MenuTrigger
            render={
              <Button
                variant="outline"
                size="sm"
                className="w-full justify-between sm:w-44"
                aria-label={gt`Usage and machines: ${{ enabled }} of ${{ total }} on`}
              />
            }
          >
            <T>
              <Var>{enabled}</Var> of <Var>{total}</Var> on
            </T>
            <ChevronDownIcon aria-hidden />
          </MenuTrigger>
          <MenuPopup align="end">
            {SIDEBAR_METERS.map((part) => (
              <MenuCheckboxItem
                key={part}
                indicatorPlacement="end"
                checked={!hidden.includes(part)}
                onCheckedChange={(checked) =>
                  setHidden((current) =>
                    checked ? current.filter((value) => value !== part) : [...current, part],
                  )
                }
              >
                {labels[part]}
              </MenuCheckboxItem>
            ))}
          </MenuPopup>
        </Menu>
      }
    />
  );
}
