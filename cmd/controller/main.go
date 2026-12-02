package main

import "iot-lab/internal/app"

func main() {
	app.Main("controller", app.RunController)
}
