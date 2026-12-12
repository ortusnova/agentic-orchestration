import { mount } from "svelte";
import "./tokens.css";
import App from "./App.svelte";
import { installClientErrorHandlers } from "./lib/telemetry";

installClientErrorHandlers();
mount(App, { target: document.getElementById("app")! });
