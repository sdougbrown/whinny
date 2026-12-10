package cli

import (
	"encoding/json"
	"io"
	"slices"

	"github.com/sdougbrown/cli-contract"
	"github.com/sdougbrown/cli-contract/registry"
	"github.com/sdougbrown/whinny/internal/transport"
)

func writeManifest(w io.Writer, app *clicontract.App, providers map[string]transport.Provider, shared bool) error {
	projection := *app
	projection.CommonFlags = nil
	projection.Commands = nil
	for _, cmd := range app.Commands {
		switch cmd.Name {
		case "post", "history", "rooms", "reactions", "quiet", "resume", "breaker-clear", "version":
			projection.Commands = append(projection.Commands, cmd)
		case "watch":
			watch := *cmd
			watch.Subcommands = nil
			for _, sub := range cmd.Subcommands {
				switch sub.Name {
				case "list", "cancel":
					watch.Subcommands = append(watch.Subcommands, sub)
				case "add":
					add := *sub
					if !shared {
						add.Flags = slices.DeleteFunc(slices.Clone(sub.Flags), func(flag clicontract.Flag) bool {
							return flag.Name == "owner" || flag.Name == "on-fire"
						})
					}
					watch.Subcommands = append(watch.Subcommands, &add)
				}
			}
			projection.Commands = append(projection.Commands, &watch)
		}
	}
	data, err := registry.Manifest(&projection, registry.Options{Binary: app.Name})
	if err != nil {
		return err
	}
	var manifest map[string]json.RawMessage
	if err := json.Unmarshal(data, &manifest); err != nil {
		return err
	}
	var tools map[string]map[string]json.RawMessage
	if err := json.Unmarshal(manifest["tools"], &tools); err != nil {
		return err
	}
	env := map[string]string{}
	for _, key := range []string{"WHINNY_TRANSPORT", "WHINNY_DB", "WHINNY_RATE_PER_MINUTE"} {
		env[key] = "env?:" + key
	}
	for _, provider := range providers {
		for _, key := range provider.ToolEnv {
			env[key] = "env?:" + key
		}
	}
	envJSON, err := json.Marshal(env)
	if err != nil {
		return err
	}
	for _, tool := range tools {
		tool["env"] = envJSON
	}
	manifest["tools"], err = json.Marshal(tools)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(manifest)
}
