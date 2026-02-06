#!/usr/bin/env bash

SERVICE="postgresql"

# Function to show usage
usage() {
  echo "Usage: $0 [--on | --off]"
  echo "  --on     Start PostgreSQL"
  echo "  --off    Stop PostgreSQL"
  echo "No flag  : Toggle PostgreSQL on/off"
  exit 1
}

# Check arguments
if [[ $# -gt 1 ]]; then
  usage
fi

if [[ $# -eq 1 ]]; then
  case $1 in
    --on)
      sudo systemctl start $SERVICE
      echo "PostgreSQL started."
      exit 0
      ;;
    --off)
      sudo systemctl stop $SERVICE
      echo "PostgreSQL stopped."
      exit 0
      ;;
    *)
      usage
      ;;
  esac
fi

# No flag: toggle
if systemctl is-active --quiet $SERVICE; then
  sudo systemctl stop $SERVICE
  echo "PostgreSQL stopped."
else
  sudo systemctl start $SERVICE
  echo "PostgreSQL started."
fi
