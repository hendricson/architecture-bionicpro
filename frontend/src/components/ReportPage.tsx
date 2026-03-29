import React, { useState, useEffect } from 'react';

interface Report {
  report_date: string;
  username: string;
  first_name: string | null;
  last_name: string | null;
  email: string | null;
  prosthesis_model: string | null;
  purchase_date: string | null;
  warranty_until: string | null;
  total_movements: number;
  avg_battery_level: number;
  avg_load_kg: number;
  total_usage_minutes: number;
  generated_at: string;
}

const ReportPage: React.FC = () => {
  const [authenticated, setAuthenticated] = useState<boolean | null>(null);
  const [username, setUsername] = useState('');
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [report, setReport] = useState<Report | null>(null);

  useEffect(() => {
    fetch('/auth/status', { credentials: 'include' })
      .then(r => r.json())
      .then(data => {
        setAuthenticated(data.authenticated);
        if (data.authenticated) setUsername(data.username);
      })
      .catch(() => setAuthenticated(false));
  }, []);

  const fetchReport = async () => {
    setLoading(true);
    setError(null);
    setReport(null);
    try {
      const response = await fetch('/auth/reports', { credentials: 'include' });
      if (response.status === 401) {
        setAuthenticated(false);
        return;
      }
      if (response.status === 404) {
        setError('Report not found. The ETL process may not have run yet.');
        return;
      }
      if (!response.ok) {
        const body = await response.json().catch(() => ({}));
        setError(body.error || 'Failed to load report.');
        return;
      }
      const { cdn_url } = await response.json();
      const cdnResponse = await fetch(cdn_url);
      if (!cdnResponse.ok) {
        setError('Failed to load report from CDN.');
        return;
      }
      const data: Report = await cdnResponse.json();
      setReport(data);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'An error occurred');
    } finally {
      setLoading(false);
    }
  };

  if (authenticated === null) {
    return <div className="flex items-center justify-center min-h-screen">Loading...</div>;
  }

  if (!authenticated) {
    return (
      <div className="flex flex-col items-center justify-center min-h-screen bg-gray-100">
        <a href="/auth/login">
          <button className="px-4 py-2 bg-blue-500 text-white rounded hover:bg-blue-600">
            Login
          </button>
        </a>
      </div>
    );
  }

  return (
    <div className="flex flex-col items-center justify-center min-h-screen bg-gray-100">
      <div className="p-8 bg-white rounded-lg shadow-md w-full max-w-lg">
        <h1 className="text-2xl font-bold mb-2">Usage Reports</h1>
        <p className="mb-6 text-gray-500">Logged in as: {username}</p>

        <button
          onClick={fetchReport}
          disabled={loading}
          className={`w-full px-4 py-2 bg-blue-500 text-white rounded hover:bg-blue-600 ${
            loading ? 'opacity-50 cursor-not-allowed' : ''
          }`}
        >
          {loading ? 'Loading report...' : 'Get my report'}
        </button>

        {error && (
          <div className="mt-4 p-4 bg-red-100 text-red-700 rounded">{error}</div>
        )}

        {report && (
          <div className="mt-6 space-y-3">
            <h2 className="text-lg font-semibold border-b pb-1">Prosthesis</h2>
            <Row label="Model" value={report.prosthesis_model} />
            <Row label="Purchased" value={report.purchase_date} />
            <Row label="Warranty until" value={report.warranty_until} />

            <h2 className="text-lg font-semibold border-b pb-1 mt-4">Telemetry</h2>
            <Row label="Total movements" value={String(report.total_movements)} />
            <Row label="Avg battery level" value={`${report.avg_battery_level}%`} />
            <Row label="Avg load" value={`${report.avg_load_kg} kg`} />
            <Row label="Total usage" value={`${report.total_usage_minutes} min`} />

            <p className="text-xs text-gray-400 pt-2">
              Report date: {report.report_date} | Generated: {new Date(report.generated_at).toLocaleString()}
            </p>
          </div>
        )}

        <div className="mt-6">
          <a href="/auth/logout" className="text-sm text-gray-500 hover:underline">
            Logout
          </a>
        </div>
      </div>
    </div>
  );
};

const Row: React.FC<{ label: string; value: string | null | undefined }> = ({ label, value }) => (
  <div className="flex justify-between text-sm">
    <span className="text-gray-500">{label}</span>
    <span className="font-medium">{value ?? '-'}</span>
  </div>
);

export default ReportPage;