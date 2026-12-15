import { pool } from "./config/database.js";
import express from "express";

const app = express();

const PORT = 3000;

app.use(express.json());

app.get("/health/db", async (_req, res) => {
  try {
    const result = await pool.query("SELECT NOW()");

    res.status(200).json({
      status: "OK",
      database: "connected",
      time: result.rows[0].now,
    });
  } catch (error) {
    console.error("Database health check failed: ", error);

    res.status(500).json({
      status: "Error",
      message: "Disconnected",
    });
  }
});

app.get("/api/v1", (_req, res) => {
  res.status(200).json({
    application: "Financial Infrastructure API",
    version: "1.0.0",
    status: "running",
  });
});

app.listen(PORT, () => {
  console.log(`Server is running at http://localhost:${PORT}`);
});
