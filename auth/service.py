"""
backend/auth/service.py

Authentication service with JWT token generation/verification and password hashing.
Uses PyJWT for JWT and bcrypt for password hashing.
All token expiries use datetime.now(timezone.utc) per NFR-007.
"""

from __future__ import annotations

from datetime import datetime, timezone, timedelta
from typing import Optional
import os

import jwt
import bcrypt

import asyncpg

from dotenv import load_dotenv

load_dotenv()

# JWT Configuration
# In production, this should be loaded from environment variables
SECRET_KEY = os.getenv("SECRET_KEY")
ALGORITHM = os.getenv("ALGORITHM")
ACCESS_TOKEN_EXPIRE_HOURS = int(os.getenv("ACCESS_TOKEN_EXPIRE_HOURS"))


class AuthService:
    """Service class for authentication operations."""
    
    def __init__(self, db: asyncpg.Connection):
        self.db = db
    
    @staticmethod
    def verify_password(plain_password: str, hashed_password: str) -> bool:
        """Verify a plaintext password against a bcrypt hash."""
        try:
            return bcrypt.checkpw(
                plain_password.encode('utf-8'),
                hashed_password.encode('utf-8')
            )
        except Exception:
            return False
    
    @staticmethod
    def hash_password(password: str) -> str:
        """Hash a plaintext password using bcrypt."""
        password_bytes = password.encode('utf-8')
        salt = bcrypt.gensalt()
        return bcrypt.hashpw(password_bytes, salt).decode('utf-8')
    
    async def authenticate_user(self, username: str, password: str) -> Optional[dict]:
        """
        Authenticate a user by username and password.
        """
        row = await self.db.fetchrow(
            """
            SELECT id, username, password_hash, created_at, deleted_at
            FROM operators
            WHERE LOWER(username) = LOWER($1) AND deleted_at IS NULL
            """,
            username
        )
        
        if not row:
            print(f"🚨 LOGIN FAILED: User '{username}' not found in database.")
            return None
            
        operator = dict(row)
        
        if not self.verify_password(password, operator["password_hash"]):
            print(f"🚨 LOGIN FAILED: Password mismatch for user '{username}'.")
            return None
            
        print(f"✅ LOGIN SUCCESS: User '{username}' authenticated successfully.")
        return operator
    
    @staticmethod
    def create_access_token(subject: str, expires_delta: Optional[timedelta] = None) -> str:
        """
        Create a JWT access token.
        Uses datetime.now(timezone.utc) for all timestamps per NFR-007.
        
        Args:
            subject: Token subject (typically username)
            expires_delta: Optional custom expiration time
            
        Returns:
            Encoded JWT token string
        """
        now = datetime.now(timezone.utc)
        
        if expires_delta:
            expire = now + expires_delta
        else:
            expire = now + timedelta(hours=ACCESS_TOKEN_EXPIRE_HOURS)
        
        payload = {
            "sub": subject,
            "exp": int(expire.timestamp()),
            "iat": int(now.timestamp()),
        }
        
        return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)
    
    @staticmethod
    def decode_token(token: str) -> dict:
        """
        Decode and verify a JWT token.
        
        Args:
            token: JWT token string
            
        Returns:
            Decoded token payload dict
            
        Raises:
            jwt.ExpiredSignatureError: If token has expired
            jwt.InvalidTokenError: If token is invalid
        """
        return jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
    
    @staticmethod
    def verify_token(token: str) -> tuple[bool, Optional[str], Optional[str]]:
        """
        Verify a JWT token and return status, error type, and error detail.
        
        Args:
            token: JWT token string
            
        Returns:
            Tuple of (is_valid, error_type, error_detail)
            If valid, error_type and error_detail are None
        """
        try:
            payload = AuthService.decode_token(token)
            return True, None, None
        except jwt.ExpiredSignatureError:
            return False, "https://dba-system.example.com/errors/auth-failed", "Token has expired."
        except jwt.InvalidTokenError:
            return False, "https://dba-system.example.com/errors/auth-failed", "Invalid token."