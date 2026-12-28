package noaelinruntime

import (
	"context"
	"os/exec"
)

func badExec(ctx context.Context) {
	_ = exec.Command("ael", "check")                        // want "ao runtime code must not execute the ael binary"
	_ = exec.CommandContext(ctx, "ael", "--no-daemon")      // want "ao runtime code must not execute the ael binary"
	_ = ".ael/kcl.mod"                                      // want "ao runtime code must not inspect .ael/kcl.mod"
	_ = ".ael/ael.pins"                                     // want "ao runtime code must not inspect .ael/ael.pins"
	_ = "run ael --no-daemon check"                         // want "ao runtime code must not inspect ael --no-daemon"
}

func goodCode(ctx context.Context) {
	_ = exec.CommandContext(ctx, "git", "status")
	_ = ".ael/**"
}
