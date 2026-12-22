interface AppLogoProps {
  className?: string;
}

export function AppLogo({ className = 'w-20 h-20' }: AppLogoProps) {
  return (
    <svg
      viewBox="0 0 108 108"
      className={className}
      role="img"
      aria-label="Torrent Stream"
    >
      <circle cx="54" cy="54" r="40" fill="#6c5ce7" />
      <path d="M42,35L72,54L42,73Z" fill="#FFFFFF" />
    </svg>
  );
}
