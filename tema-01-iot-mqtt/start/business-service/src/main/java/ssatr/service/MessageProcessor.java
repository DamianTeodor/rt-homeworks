package ssatr.service;

import java.util.Locale;
import java.util.concurrent.BlockingQueue;

/**
 * Preia mesajele de un anumit tip ("telemetry", "alarm" sau "status") din coada
 * inbox, le salvează și actualizează dashboard-ul.
 *
 * Formatul mesajelor (câmpuri separate prin ";"):
 *   telemetry:  deviceId;timestamp;temperatura
 *   alarm:      deviceId;timestamp;temperatura;prag
 *   status:     deviceId;timestamp;text
 */
public class MessageProcessor implements Runnable {

    private final String kind;
    private final BlockingQueue<String> inbox;
    private final CsvStorage storage;
    private final Dashboard dashboard;

    public MessageProcessor(String kind, BlockingQueue<String> inbox, CsvStorage storage, Dashboard dashboard) {
        this.kind = kind;
        this.inbox = inbox;
        this.storage = storage;
        this.dashboard = dashboard;
    }

    @Override
    public void run() {
        try {
            while (true) {
                String message = inbox.take();
                storage.append(kind, message);

                try {
                    String[] fields = message.split(";", -1);
                    switch (kind) {
                        case "telemetry":
                            if (fields.length != 3) {
                                throw new IllegalArgumentException("telemetria necesita 3 campuri");
                            }
                            String telemetryDevice = fields[0].trim();
                            long telemetryTimestamp = Long.parseLong(fields[1].trim());
                            double telemetryTemperature = Double.parseDouble(fields[2].trim());
                            dashboard.updateTelemetry(
                                    telemetryDevice, telemetryTimestamp, telemetryTemperature);
                            break;
                        case "alarm":
                            if (fields.length != 4) {
                                throw new IllegalArgumentException("alarma necesita 4 campuri");
                            }
                            String alarmDevice = fields[0].trim();
                            long alarmTimestamp = Long.parseLong(fields[1].trim());
                            double alarmTemperature = Double.parseDouble(fields[2].trim());
                            Double.parseDouble(fields[3].trim());
                            dashboard.updateAlarm(alarmDevice, alarmTimestamp, alarmTemperature);
                            System.out.printf(Locale.US,
                                    "[ALARMA] device=%s temperatura=%.2f timp=%d%n",
                                    alarmDevice, alarmTemperature, alarmTimestamp);
                            break;
                        case "status":
                            if (fields.length != 3) {
                                throw new IllegalArgumentException("statusul necesita 3 campuri");
                            }
                            String statusDevice = fields[0].trim();
                            long statusTimestamp = Long.parseLong(fields[1].trim());
                            dashboard.updateStatus(statusDevice, statusTimestamp);
                            System.out.println("[STATUS] " + message);
                            break;
                        default:
                            throw new IllegalArgumentException("tip de mesaj necunoscut: " + kind);
                    }
                } catch (Exception ex) {
                    System.out.println("[EROARE MESAJ " + kind + "] " + ex.getMessage()
                            + ": " + message);
                }
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
