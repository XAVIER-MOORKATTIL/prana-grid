"use strict";

const SAMPLE_COUNT = 1024;
const WAVE_POINTS = 512;
const VOLTAGE_BASE_MV = 230000;
const VOLTAGE_SCALE_MV = 23000;
const CURRENT_BASE_MA = 12000;
const CURRENT_SCALE_MA = 2000;
const waveVoltage = new Float32Array(WAVE_POINTS);
const waveCurrent = new Float32Array(WAVE_POINTS);
let waveHead = 0;
let receivedSamples = 0;
let wasm;
let wasmInput;
let wasmOutput;
let inputHead = 0;
let previousTimestamp = null;
let packetDrops = 0;
let frameCount = 0;
let previousFpsTime = performance.now();

const ui = {
  connectionLamp: document.getElementById("connection-lamp"),
  connectionStatus: document.getElementById("connection-status"),
  thd: document.getElementById("thd"),
  fps: document.getElementById("fps"),
  outOfOrder: document.getElementById("out-of-order"),
  packetLoss: document.getElementById("packet-loss"),
  drops: document.getElementById("drops"),
  ingestion: document.getElementById("ingestion"),
  clock: document.getElementById("clock")
};

function updateConnection(isConnected, text) {
  ui.connectionLamp.classList.toggle("online", isConnected);
  ui.connectionStatus.textContent = text;
}

function pushSample(voltageMv, currentMa) {
  const voltage = (voltageMv - VOLTAGE_BASE_MV) / VOLTAGE_SCALE_MV;
  const current = (currentMa - CURRENT_BASE_MA) / CURRENT_SCALE_MA;
  waveVoltage[waveHead] = voltage;
  waveCurrent[waveHead] = current;
  waveHead = (waveHead + 1) % WAVE_POINTS;
  wasmInput[inputHead] = voltage;
  inputHead = (inputHead + 1) % SAMPLE_COUNT;
  receivedSamples = Math.min(SAMPLE_COUNT, receivedSamples + 1);
}

function receiveFrame(buffer) {
  if (buffer.byteLength !== 24) {
    packetDrops += 1;
    return;
  }
  const frame = new DataView(buffer);
  const timestamp = Number(frame.getBigUint64(4, false));
  if (previousTimestamp !== null && timestamp > previousTimestamp + 1) {
    packetDrops += timestamp - previousTimestamp - 1;
  }
  previousTimestamp = timestamp;
  pushSample(frame.getUint32(12, false), frame.getUint32(16, false));
}

function connectStream() {
  const socketUrl = `${location.protocol === "https:" ? "wss:" : "ws:"}//${location.host}/stream`;
  const socket = new WebSocket(socketUrl);
  socket.binaryType = "arraybuffer";
  socket.onopen = () => updateConnection(true, "STREAM ONLINE");
  socket.onmessage = event => {
    if (event.data instanceof ArrayBuffer) receiveFrame(event.data);
  };
  socket.onerror = () => updateConnection(false, "STREAM ERROR");
  socket.onclose = () => {
    updateConnection(false, "RECONNECTING");
    window.setTimeout(connectStream, 1200);
  };
}

async function loadWasm() {
  const response = await fetch("/prana_dsp.wasm");
  if (!response.ok) throw new Error(`WASM request failed: HTTP ${response.status}`);
  const result = await WebAssembly.instantiateStreaming(response, {});
  wasm = result.instance.exports;
  wasmInput = new Float32Array(wasm.memory.buffer, wasm.get_input_ptr(), SAMPLE_COUNT);
  wasmOutput = new Float32Array(wasm.memory.buffer, wasm.get_output_ptr(), SAMPLE_COUNT);
}

function createRenderer(canvas, colors, maxBins) {
  const gl = canvas.getContext("webgl2", { antialias: true, alpha: false });
  if (!gl) throw new Error("WebGL2 is unavailable in this browser");
  const vertexSource = `#version 300 es
    in vec2 a_position;
    void main() { gl_Position = vec4(a_position, 0.0, 1.0); }`;
  const fragmentSource = `#version 300 es
    precision highp float;
    uniform vec3 u_color;
    out vec4 outColor;
    void main() { outColor = vec4(u_color, 1.0); }`;

  function compile(type, source) {
    const shader = gl.createShader(type);
    gl.shaderSource(shader, source);
    gl.compileShader(shader);
    if (!gl.getShaderParameter(shader, gl.COMPILE_STATUS)) {
      const message = gl.getShaderInfoLog(shader);
      gl.deleteShader(shader);
      throw new Error(`WebGL shader compile failed: ${message}`);
    }
    return shader;
  }

  const program = gl.createProgram();
  gl.attachShader(program, compile(gl.VERTEX_SHADER, vertexSource));
  gl.attachShader(program, compile(gl.FRAGMENT_SHADER, fragmentSource));
  gl.linkProgram(program);
  if (!gl.getProgramParameter(program, gl.LINK_STATUS)) {
    throw new Error(`WebGL program link failed: ${gl.getProgramInfoLog(program)}`);
  }
  const buffer = gl.createBuffer();
  const position = gl.getAttribLocation(program, "a_position");
  const colorLocation = gl.getUniformLocation(program, "u_color");
  const colorValues = colors.map(color => color.map(value => value / 255));

  function resize() {
    const ratio = Math.min(window.devicePixelRatio || 1, 2);
    const width = Math.max(1, Math.floor(canvas.clientWidth * ratio));
    const height = Math.max(1, Math.floor(canvas.clientHeight * ratio));
    if (canvas.width !== width || canvas.height !== height) {
      canvas.width = width;
      canvas.height = height;
    }
    gl.viewport(0, 0, width, height);
  }

  function draw(data, colorIndex, gain = 1, binCount = data.length) {
    if (binCount < 2) return;
    const vertices = new Float32Array(binCount * 2);
    for (let index = 0; index < binCount; index += 1) {
      const x = index / (binCount - 1) * 2 - 1;
      const y = Math.max(-0.96, Math.min(0.96, data[index] * gain));
      vertices[index * 2] = x;
      vertices[index * 2 + 1] = y;
    }
    gl.useProgram(program);
    gl.bindBuffer(gl.ARRAY_BUFFER, buffer);
    gl.bufferData(gl.ARRAY_BUFFER, vertices, gl.DYNAMIC_DRAW);
    gl.enableVertexAttribArray(position);
    gl.vertexAttribPointer(position, 2, gl.FLOAT, false, 0, 0);
    gl.uniform3fv(colorLocation, colorValues[colorIndex]);
    gl.drawArrays(gl.LINE_STRIP, 0, binCount);
  }

  function begin() {
    resize();
    gl.clearColor(0.08, 0.11, 0.12, 1);
    gl.clear(gl.COLOR_BUFFER_BIT);
    gl.enable(gl.BLEND);
    gl.blendFunc(gl.SRC_ALPHA, gl.ONE_MINUS_SRC_ALPHA);
  }

  return { begin, draw, resize, maxBins };
}

const voltageColor = [115, 224, 178];
const currentColor = [99, 168, 255];
const spectrumColor = [240, 189, 104];
let waveformRenderer;
let spectrumRenderer;

function orderedWave(source) {
  const ordered = new Float32Array(source.length);
  for (let index = 0; index < source.length; index += 1) {
    ordered[index] = source[(waveHead + index) % source.length];
  }
  return ordered;
}

function updateMetrics(now) {
  frameCount += 1;
  const elapsed = now - previousFpsTime;
  if (elapsed >= 500) {
    ui.fps.textContent = String(Math.round(frameCount * 1000 / elapsed));
    frameCount = 0;
    previousFpsTime = now;
  }
  ui.drops.textContent = String(packetDrops);
  ui.clock.textContent = new Date().toLocaleTimeString();
}

function render(now) {
  if (wasm) {
    waveformRenderer.begin();
    waveformRenderer.draw(orderedWave(waveVoltage), 0, 0.9);
    waveformRenderer.draw(orderedWave(waveCurrent), 1, 0.9);

    spectrumRenderer.begin();
    if (receivedSamples === SAMPLE_COUNT) {
      const thd = wasm.compute_fft_thd();
      ui.thd.textContent = thd.toFixed(2);
      const binCount = Math.min(256, spectrumRenderer.maxBins);
      spectrumRenderer.draw(wasmOutput, 0, 3.5, binCount);
    }
  }
  updateMetrics(now);
  requestAnimationFrame(render);
}

async function updateIngestionRate() {
  let previousTotal = null;
  while (true) {
    try {
      const response = await fetch("/health", { cache: "no-store" });
      if (!response.ok) throw new Error(`Health request failed: HTTP ${response.status}`);
      const health = await response.json();
      if (!Number.isFinite(health.out_of_order_recovered) || !Number.isFinite(health.packet_loss_percent)) {
        throw new Error("Health response is missing dashboard telemetry counters");
      }
      if (previousTotal !== null) {
        ui.ingestion.textContent = String(Math.max(0, health.total_frames_ingested - previousTotal));
      }
      ui.outOfOrder.textContent = String(health.out_of_order_recovered);
      ui.packetLoss.textContent = health.packet_loss_percent.toFixed(2);
      previousTotal = health.total_frames_ingested;
    } catch (error) {
      console.error("Unable to read ingestion metrics:", error);
    }
    await new Promise(resolve => window.setTimeout(resolve, 1000));
  }
}

async function start() {
  await loadWasm();
  waveformRenderer = createRenderer(document.getElementById("waveform"), [voltageColor, currentColor], WAVE_POINTS);
  spectrumRenderer = createRenderer(document.getElementById("spectrum"), [spectrumColor], 256);
  window.addEventListener("resize", () => {
    waveformRenderer.resize();
    spectrumRenderer.resize();
  });
  connectStream();
  updateIngestionRate();
  requestAnimationFrame(render);
}

start().catch(error => {
  console.error("Dashboard initialization failed:", error);
  updateConnection(false, "INITIALIZATION ERROR");
});
