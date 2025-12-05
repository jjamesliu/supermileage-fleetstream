package simulator

import (
	"crypto/sha256"
	"encoding/binary"
)

// HeterogeneousRunConfig derives one deterministic synthetic vehicle config
// from a fleet seed and stable vehicle identity. It samples provisional
// experimental ranges; these are not verified UCLA vehicle specifications.
// The generator is local to this call and never shared between goroutines.
func HeterogeneousRunConfig(base RunConfig, seed int64) RunConfig {
	var seedBytes [8]byte
	binary.LittleEndian.PutUint64(seedBytes[:], uint64(seed))
	hash := sha256.New()
	_, _ = hash.Write(seedBytes[:])
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write([]byte(base.VehicleID))
	digest := hash.Sum(nil)
	rng := stableGenerator{state: binary.LittleEndian.Uint64(digest[:8])}

	base.Vehicle.MassKg = rng.between(120, 150)
	base.Vehicle.MaxMotorPowerW = rng.between(1000, 1400)
	base.Vehicle.RollingResistance = rng.between(0.005, 0.012)
	base.Vehicle.DragConstant = rng.between(0.09, 0.14)
	base.Vehicle.DrivetrainEfficiency = rng.between(0.80, 0.95)
	base.Electrical.WheelRadiusM = rng.between(0.22, 0.28)
	base.Electrical.GearRatio = rng.between(2.5, 3.5)
	base.InitialSpeedMPS = rng.between(0, 4)
	base.Controller.TargetSpeedMPS = rng.between(6, 10)
	return base
}

// stableGenerator is SplitMix64, kept here instead of math/rand so seeded
// configurations do not depend on goroutine order or a shared RNG.
type stableGenerator struct{ state uint64 }

func (rng *stableGenerator) next() uint64 {
	rng.state += 0x9e3779b97f4a7c15
	z := rng.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (rng *stableGenerator) between(minimum, maximum float64) float64 {
	unit := float64(rng.next()>>11) / (1 << 53)
	return minimum + unit*(maximum-minimum)
}
