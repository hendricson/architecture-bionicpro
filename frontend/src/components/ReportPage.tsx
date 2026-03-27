import React, { useState, useEffect } from 'react';

const ReportPage: React.FC = () => {
  const [authenticated, setAuthenticated] = useState<boolean | null>(null);
  const [username, setUsername] = useState('');
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    fetch('/auth/status', { credentials: 'include' })
      .then(r => r.json())
      .then(data => {
        setAuthenticated(data.authenticated);
        if (data.authenticated) setUsername(data.username);
      })
      .catch(() => setAuthenticated(false));
  }, []);

  const downloadReport = async () => {
    setLoading(true);
    setError(null);
    try {
      const response = await fetch('/auth/reports', { credentials: 'include' });
      if (response.status === 401) {
        setAuthenticated(false);
        return;
      }
      const data = await response.json();
      console.log('Report data:', data);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'An error occurred');
    } finally {
      setLoading(false);
    }
  };

  if (authenticated === null) {
    return <div>Loading...</div>;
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
      <div className="p-8 bg-white rounded-lg shadow-md">
        <h1 className="text-2xl font-bold mb-6">Usage Reports</h1>
        <p className="mb-4 text-gray-600">Logged in as: {username}</p>
        <button
          onClick={downloadReport}
          disabled={loading}
          className={`px-4 py-2 bg-blue-500 text-white rounded hover:bg-blue-600 ${
            loading ? 'opacity-50 cursor-not-allowed' : ''
          }`}
        >
          {loading ? 'Generating Report...' : 'Download Report'}
        </button>
        {error && (
          <div className="mt-4 p-4 bg-red-100 text-red-700 rounded">{error}</div>
        )}
        <div className="mt-4">
          <a href="/auth/logout" className="text-sm text-gray-500 hover:underline">
            Logout
          </a>
        </div>
      </div>
    </div>
  );
};

export default ReportPage;